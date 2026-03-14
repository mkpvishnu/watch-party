const express = require('express');
const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');
const crypto = require('crypto');

const ROOM_CODE_REGEX = /^[A-F0-9]{6}$/;
const ALLOWED_TYPES = new Set([
  'create-room',
  'join-room',
  'offer',
  'answer',
  'ice-candidate',
  'request-renegotiation',
  'stream-ended',
  'chat',
]);

const LIMITS = {
  MAX_MESSAGE_BYTES: 128 * 1024,
  MAX_CHAT_CHARS: 500,
  MAX_SDP_CHARS: 64 * 1024,
  MAX_CANDIDATE_CHARS: 4096,
};
const DEFAULT_HEARTBEAT_INTERVAL_MS = 15_000;

function isPlainObject(value) {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function generateRoomCode() {
  return crypto.randomBytes(3).toString('hex').toUpperCase();
}

function generateUniqueRoomCode(rooms) {
  for (let attempt = 0; attempt < 10; attempt += 1) {
    const code = generateRoomCode();
    if (!rooms.has(code)) {
      return code;
    }
  }
  return null;
}

function normalizeRoomCode(room) {
  if (typeof room !== 'string') return null;
  const code = room.trim().toUpperCase();
  if (!ROOM_CODE_REGEX.test(code)) return null;
  return code;
}

function sendJSON(ws, data) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(data));
  }
}

function sendError(ws, message) {
  sendJSON(ws, { type: 'error', data: message });
}

function normalizeHeartbeatIntervalMs(value) {
  if (!Number.isFinite(value)) return DEFAULT_HEARTBEAT_INTERVAL_MS;
  const rounded = Math.floor(value);
  return Math.max(1_000, rounded);
}

function validateSessionDescription(expectedType, data) {
  return (
    isPlainObject(data) &&
    data.type === expectedType &&
    typeof data.sdp === 'string' &&
    data.sdp.length > 0 &&
    data.sdp.length <= LIMITS.MAX_SDP_CHARS
  );
}

function validateIceCandidate(data) {
  if (!isPlainObject(data)) return false;
  if (typeof data.candidate !== 'string') return false;
  if (data.candidate.length > LIMITS.MAX_CANDIDATE_CHARS) return false;

  if (data.sdpMid !== undefined && data.sdpMid !== null && typeof data.sdpMid !== 'string') {
    return false;
  }

  if (data.sdpMLineIndex !== undefined && data.sdpMLineIndex !== null) {
    if (!Number.isInteger(data.sdpMLineIndex) || data.sdpMLineIndex < 0) {
      return false;
    }
  }

  return true;
}

function getRoomForSocket(ws, rooms) {
  if (!ws._roomCode || !ws._role) return null;
  const roomObj = rooms.get(ws._roomCode);
  if (!roomObj) return null;

  if (ws._role === 'host' && roomObj.host !== ws) return null;
  if (ws._role === 'viewer' && roomObj.viewer !== ws) return null;
  return roomObj;
}

function detachSocketFromRoom(ws, rooms, log = console.log) {
  const code = ws._roomCode;
  const role = ws._role;

  ws._roomCode = null;
  ws._role = null;

  if (!code || !role) return;

  const roomObj = rooms.get(code);
  if (!roomObj) return;

  if (role === 'host' && roomObj.host === ws) {
    roomObj.host = null;
    if (roomObj.viewer) {
      const viewerSocket = roomObj.viewer;
      roomObj.viewer = null;
      viewerSocket._roomCode = null;
      viewerSocket._role = null;
      sendJSON(viewerSocket, { type: 'host-disconnected' });
    }
    rooms.delete(code);
    log(`Room ${code} destroyed (host left)`);
    return;
  }

  if (role === 'viewer' && roomObj.viewer === ws) {
    roomObj.viewer = null;
    sendJSON(roomObj.host, { type: 'viewer-disconnected' });
    log(`Viewer left room ${code}`);
  }

  if (!roomObj.host && !roomObj.viewer) {
    rooms.delete(code);
  }
}

function terminateSocket(ws, rooms, log) {
  if (!ws) return;
  detachSocketFromRoom(ws, rooms, log);
  if (ws.readyState === 3) return;
  try {
    ws.terminate();
  } catch {
    // noop
  }
}

function isSocketStale(ws, heartbeatIntervalMs, now = Date.now()) {
  if (!ws || ws.readyState !== 1) return true;
  if (ws._isAlive === false) {
    const lastPingAt = Number.isFinite(ws._lastPingAt) ? ws._lastPingAt : 0;
    return now - lastPingAt >= heartbeatIntervalMs;
  }
  return false;
}

function createWatchPartyServer(options = {}) {
  const app = express();
  app.use(express.static(path.join(__dirname, 'public')));

  const certPath = options.certPath || path.join(__dirname, 'cert.pem');
  const keyPath = options.keyPath || path.join(__dirname, 'key.pem');
  const useHttps = typeof options.useHttps === 'boolean'
    ? options.useHttps
    : fs.existsSync(certPath) && fs.existsSync(keyPath);
  const enableLogs = options.enableLogs !== false;
  const heartbeatIntervalMs = normalizeHeartbeatIntervalMs(options.heartbeatIntervalMs);
  const log = enableLogs ? (...args) => console.log(...args) : () => {};

  let server;
  let protocol;
  if (useHttps) {
    server = https.createServer({
      cert: fs.readFileSync(certPath),
      key: fs.readFileSync(keyPath),
    }, app);
    protocol = 'https';
  } else {
    server = http.createServer(app);
    protocol = 'http';
    if (enableLogs) {
      console.warn('WARNING: No cert.pem/key.pem found. Running HTTP — screen sharing will only work on localhost.');
    }
  }

  const wss = new WebSocketServer({ server });
  const rooms = new Map();

  function runHeartbeatSweep() {
    const now = Date.now();
    for (const ws of wss.clients) {
      if (ws.readyState !== 1) {
        terminateSocket(ws, rooms, log);
        continue;
      }

      if (isSocketStale(ws, heartbeatIntervalMs, now)) {
        terminateSocket(ws, rooms, log);
        continue;
      }

      ws._isAlive = false;
      ws._lastPingAt = now;
      try {
        ws.ping();
      } catch {
        terminateSocket(ws, rooms, log);
      }
    }
  }

  const heartbeatTimer = setInterval(runHeartbeatSweep, heartbeatIntervalMs);
  if (typeof heartbeatTimer.unref === 'function') {
    heartbeatTimer.unref();
  }

  function stopHeartbeat() {
    clearInterval(heartbeatTimer);
  }

  wss.once('close', stopHeartbeat);
  server.once('close', stopHeartbeat);

  wss.on('connection', (ws) => {
    ws._roomCode = null;
    ws._role = null;
    ws._isAlive = true;
    ws._lastPingAt = Date.now();

    ws.on('pong', () => {
      ws._isAlive = true;
    });

    ws.on('message', (raw) => {
      const rawText = Buffer.isBuffer(raw) ? raw.toString('utf8') : String(raw);
      if (Buffer.byteLength(rawText, 'utf8') > LIMITS.MAX_MESSAGE_BYTES) {
        sendError(ws, 'Message too large.');
        return;
      }

      let msg;
      try {
        msg = JSON.parse(rawText);
      } catch {
        sendError(ws, 'Invalid JSON message.');
        return;
      }

      if (!isPlainObject(msg)) {
        sendError(ws, 'Invalid message format.');
        return;
      }

      const { type, room, data } = msg;
      if (!ALLOWED_TYPES.has(type)) {
        sendError(ws, 'Unsupported message type.');
        return;
      }

      switch (type) {
        case 'create-room': {
          detachSocketFromRoom(ws, rooms, log);

          const code = generateUniqueRoomCode(rooms);
          if (!code) {
            sendError(ws, 'Unable to create a room right now. Please try again.');
            return;
          }

          rooms.set(code, { host: ws, viewer: null });
          ws._roomCode = code;
          ws._role = 'host';
          sendJSON(ws, { type: 'room-created', room: code });
          log(`Room ${code} created`);
          break;
        }

        case 'join-room': {
          const code = normalizeRoomCode(room);
          if (!code) {
            sendError(ws, 'Invalid room code. Use a 6-character hex code.');
            return;
          }

          detachSocketFromRoom(ws, rooms, log);

          const roomObj = rooms.get(code);
          if (!roomObj) {
            sendError(ws, 'Room not found. Check the code and try again.');
            return;
          }

          if (!roomObj.host || roomObj.host.readyState !== 1) {
            rooms.delete(code);
            sendError(ws, 'Host is no longer available for this room.');
            return;
          }

          if (roomObj.viewer) {
            if (!isSocketStale(roomObj.viewer, heartbeatIntervalMs)) {
              sendError(ws, 'Room is full. Only one viewer per room.');
              return;
            }
            terminateSocket(roomObj.viewer, rooms, log);
            roomObj.viewer = null;
          }

          roomObj.viewer = ws;
          ws._roomCode = code;
          ws._role = 'viewer';
          sendJSON(ws, { type: 'joined-room', room: code });
          sendJSON(roomObj.host, { type: 'viewer-joined' });
          log(`Viewer joined room ${code}`);
          break;
        }

        case 'offer':
        case 'answer':
        case 'ice-candidate':
        case 'request-renegotiation':
        case 'stream-ended': {
          const roomObj = getRoomForSocket(ws, rooms);
          if (!roomObj) {
            sendError(ws, 'You are not currently in a room.');
            return;
          }

          if (type === 'offer' && !validateSessionDescription('offer', data)) {
            sendError(ws, 'Invalid offer payload.');
            return;
          }

          if (type === 'answer' && !validateSessionDescription('answer', data)) {
            sendError(ws, 'Invalid answer payload.');
            return;
          }

          if (type === 'ice-candidate' && !validateIceCandidate(data)) {
            sendError(ws, 'Invalid ICE candidate payload.');
            return;
          }

          const target = ws._role === 'host' ? roomObj.viewer : roomObj.host;
          if (!target || target.readyState !== 1) {
            sendError(ws, 'Peer is not connected.');
            return;
          }

          sendJSON(target, { type, data });
          break;
        }

        case 'chat': {
          if (typeof data !== 'string') {
            sendError(ws, 'Invalid chat payload.');
            return;
          }

          const text = data.trim();
          if (!text) {
            sendError(ws, 'Chat message cannot be empty.');
            return;
          }

          if (text.length > LIMITS.MAX_CHAT_CHARS) {
            sendError(ws, `Chat message too long (max ${LIMITS.MAX_CHAT_CHARS} characters).`);
            return;
          }

          const roomObj = getRoomForSocket(ws, rooms);
          if (!roomObj) {
            sendError(ws, 'You are not currently in a room.');
            return;
          }

          const target = ws._role === 'host' ? roomObj.viewer : roomObj.host;
          if (!target || target.readyState !== 1) {
            sendError(ws, 'Peer is not connected.');
            return;
          }

          sendJSON(target, { type: 'chat', data: { sender: ws._role, text } });
          break;
        }
      }
    });

    ws.on('close', () => {
      detachSocketFromRoom(ws, rooms, log);
    });

    ws.on('error', () => {
      detachSocketFromRoom(ws, rooms, log);
    });
  });

  return { app, server, wss, rooms, protocol, heartbeatIntervalMs, runHeartbeatSweep };
}

if (require.main === module) {
  const { server, protocol } = createWatchPartyServer();
  const PORT = Number(process.env.PORT) || 3000;
  server.listen(PORT, '0.0.0.0', () => {
    console.log(`Watch Party server running on ${protocol}://0.0.0.0:${PORT}`);
  });
}

module.exports = {
  createWatchPartyServer,
  LIMITS,
  ROOM_CODE_REGEX,
  DEFAULT_HEARTBEAT_INTERVAL_MS,
};
