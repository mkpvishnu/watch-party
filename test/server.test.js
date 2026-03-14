'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { once } = require('node:events');
const WebSocket = require('ws');

const { createWatchPartyServer, LIMITS } = require('../server');

const TEST_HOST = '127.0.0.1';
const MESSAGE_TIMEOUT_MS = 2000;

async function waitForMessage(client, timeoutMs = MESSAGE_TIMEOUT_MS) {
  if (client.queue.length > 0) {
    return client.queue.shift();
  }

  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      client.waiters = client.waiters.filter((waiter) => waiter !== onMessage);
      reject(new Error(`Timed out waiting for message after ${timeoutMs}ms`));
    }, timeoutMs);

    function onMessage(msg) {
      clearTimeout(timer);
      resolve(msg);
    }

    client.waiters.push(onMessage);
  });
}

function createClient(wsUrl) {
  const ws = new WebSocket(wsUrl);
  const client = {
    ws,
    queue: [],
    waiters: [],
    send(payload) {
      ws.send(JSON.stringify(payload));
    },
    sendRaw(payload) {
      ws.send(payload);
    },
  };

  ws.on('message', (data) => {
    let parsed;
    try {
      parsed = JSON.parse(String(data));
    } catch {
      parsed = { type: 'unparseable', data: String(data) };
    }

    if (client.waiters.length > 0) {
      const waiter = client.waiters.shift();
      waiter(parsed);
      return;
    }
    client.queue.push(parsed);
  });

  return client;
}

async function connectClient(wsUrl) {
  const client = createClient(wsUrl);
  await once(client.ws, 'open');
  return client;
}

async function closeClient(client) {
  if (!client) return;
  const { ws } = client;
  if (ws.readyState === WebSocket.CLOSED) return;
  ws.close();
  await once(ws, 'close').catch(() => {});
}

async function waitForClose(client, timeoutMs = MESSAGE_TIMEOUT_MS) {
  if (!client) return;
  if (client.ws.readyState === WebSocket.CLOSED) return;
  await Promise.race([
    once(client.ws, 'close'),
    new Promise((_, reject) => {
      setTimeout(() => reject(new Error(`Timed out waiting for socket close after ${timeoutMs}ms`)), timeoutMs);
    }),
  ]);
}

async function withServer(run, serverOptions = {}) {
  const {
    server,
    wss,
    rooms,
    runHeartbeatSweep,
    heartbeatIntervalMs,
  } = createWatchPartyServer({
    useHttps: false,
    enableLogs: false,
    ...serverOptions,
  });
  await new Promise((resolve) => {
    server.listen(0, TEST_HOST, resolve);
  });

  const { port } = server.address();
  const wsUrl = `ws://${TEST_HOST}:${port}`;
  const clients = [];

  const api = {
    wsUrl,
    rooms,
    runHeartbeatSweep,
    heartbeatIntervalMs,
    async connectClient() {
      const client = await connectClient(wsUrl);
      clients.push(client);
      return client;
    },
  };

  try {
    await run(api);
  } finally {
    await Promise.allSettled(clients.map((client) => closeClient(client)));
    await new Promise((resolve) => wss.close(resolve));
    await new Promise((resolve) => server.close(resolve));
  }
}

test('room creation, join flow, and message relay', async () => {
  await withServer(async ({ connectClient }) => {
    const host = await connectClient();
    host.send({ type: 'create-room' });

    const created = await waitForMessage(host);
    assert.equal(created.type, 'room-created');
    assert.match(created.room, /^[A-F0-9]{6}$/);

    const viewer = await connectClient();
    viewer.send({ type: 'join-room', room: created.room });

    const joined = await waitForMessage(viewer);
    assert.deepEqual(joined, { type: 'joined-room', room: created.room });
    assert.deepEqual(await waitForMessage(host), { type: 'viewer-joined' });

    host.send({ type: 'chat', data: 'hello from host' });
    assert.deepEqual(await waitForMessage(viewer), {
      type: 'chat',
      data: { sender: 'host', text: 'hello from host' },
    });

    viewer.send({ type: 'chat', data: 'hello from viewer' });
    assert.deepEqual(await waitForMessage(host), {
      type: 'chat',
      data: { sender: 'viewer', text: 'hello from viewer' },
    });

    host.send({ type: 'offer', data: { type: 'offer', sdp: 'v=0\r\no=- 1 1 IN IP4 0.0.0.0\r\n' } });
    assert.equal((await waitForMessage(viewer)).type, 'offer');

    viewer.send({ type: 'answer', data: { type: 'answer', sdp: 'v=0\r\no=- 2 2 IN IP4 0.0.0.0\r\n' } });
    assert.equal((await waitForMessage(host)).type, 'answer');

    host.send({
      type: 'ice-candidate',
      data: { candidate: 'candidate:1 1 udp 1 127.0.0.1 9999 typ host', sdpMid: '0', sdpMLineIndex: 0 },
    });
    assert.equal((await waitForMessage(viewer)).type, 'ice-candidate');

    viewer.send({ type: 'request-renegotiation' });
    assert.deepEqual(await waitForMessage(host), { type: 'request-renegotiation' });

    host.send({ type: 'stream-ended' });
    assert.deepEqual(await waitForMessage(viewer), { type: 'stream-ended' });
  });
});

test('join errors and one-viewer room capacity', async () => {
  await withServer(async ({ connectClient }) => {
    const viewer = await connectClient();
    viewer.send({ type: 'join-room', room: 'BAD' });
    const invalidCode = await waitForMessage(viewer);
    assert.equal(invalidCode.type, 'error');
    assert.match(invalidCode.data, /Invalid room code/);

    viewer.send({ type: 'join-room', room: 'ABC123' });
    const missingRoom = await waitForMessage(viewer);
    assert.equal(missingRoom.type, 'error');
    assert.match(missingRoom.data, /Room not found/);

    const host = await connectClient();
    host.send({ type: 'create-room' });
    const created = await waitForMessage(host);

    const viewerOne = await connectClient();
    viewerOne.send({ type: 'join-room', room: created.room });
    assert.equal((await waitForMessage(viewerOne)).type, 'joined-room');
    assert.equal((await waitForMessage(host)).type, 'viewer-joined');

    const viewerTwo = await connectClient();
    viewerTwo.send({ type: 'join-room', room: created.room });
    const roomFull = await waitForMessage(viewerTwo);
    assert.equal(roomFull.type, 'error');
    assert.match(roomFull.data, /Room is full/);
  });
});

test('disconnect cleanup notifies peer and releases room', async () => {
  await withServer(async ({ connectClient }) => {
    const host = await connectClient();
    host.send({ type: 'create-room' });
    const created = await waitForMessage(host);

    const viewer = await connectClient();
    viewer.send({ type: 'join-room', room: created.room });
    await waitForMessage(viewer);
    await waitForMessage(host);

    await closeClient(viewer);
    const viewerLeft = await waitForMessage(host);
    assert.deepEqual(viewerLeft, { type: 'viewer-disconnected' });

    const viewerTwo = await connectClient();
    viewerTwo.send({ type: 'join-room', room: created.room });
    assert.equal((await waitForMessage(viewerTwo)).type, 'joined-room');
    assert.equal((await waitForMessage(host)).type, 'viewer-joined');

    await closeClient(host);
    const hostLeft = await waitForMessage(viewerTwo);
    assert.deepEqual(hostLeft, { type: 'host-disconnected' });

    const viewerThree = await connectClient();
    viewerThree.send({ type: 'join-room', room: created.room });
    const missingRoom = await waitForMessage(viewerThree);
    assert.equal(missingRoom.type, 'error');
    assert.match(missingRoom.data, /Room not found/);
  });
});

test('validation rejects malformed and oversized payloads', async () => {
  await withServer(async ({ connectClient }) => {
    const host = await connectClient();

    host.sendRaw('{not-json');
    const invalidJson = await waitForMessage(host);
    assert.equal(invalidJson.type, 'error');
    assert.match(invalidJson.data, /Invalid JSON/);

    host.send({ type: 'unknown-message-type' });
    const unknownType = await waitForMessage(host);
    assert.equal(unknownType.type, 'error');
    assert.match(unknownType.data, /Unsupported message type/);

    host.sendRaw('x'.repeat(LIMITS.MAX_MESSAGE_BYTES + 1));
    const tooLarge = await waitForMessage(host);
    assert.equal(tooLarge.type, 'error');
    assert.match(tooLarge.data, /Message too large/);

    host.send({ type: 'create-room' });
    const created = await waitForMessage(host);

    const viewer = await connectClient();
    viewer.send({ type: 'join-room', room: created.room });
    await waitForMessage(viewer);
    await waitForMessage(host);

    host.send({ type: 'chat', data: 'x'.repeat(LIMITS.MAX_CHAT_CHARS + 1) });
    const chatTooLong = await waitForMessage(host);
    assert.equal(chatTooLong.type, 'error');
    assert.match(chatTooLong.data, /Chat message too long/);

    host.send({ type: 'offer', data: { type: 'offer', sdp: '' } });
    const invalidOffer = await waitForMessage(host);
    assert.equal(invalidOffer.type, 'error');
    assert.match(invalidOffer.data, /Invalid offer payload/);

    host.send({ type: 'ice-candidate', data: { candidate: 42 } });
    const invalidCandidate = await waitForMessage(host);
    assert.equal(invalidCandidate.type, 'error');
    assert.match(invalidCandidate.data, /Invalid ICE candidate payload/);
  });
});

test('join-room reclaims stale viewer slot', async () => {
  await withServer(async ({ connectClient, rooms, heartbeatIntervalMs }) => {
    const host = await connectClient();
    host.send({ type: 'create-room' });
    const created = await waitForMessage(host);

    const viewerOne = await connectClient();
    viewerOne.send({ type: 'join-room', room: created.room });
    assert.equal((await waitForMessage(viewerOne)).type, 'joined-room');
    assert.deepEqual(await waitForMessage(host), { type: 'viewer-joined' });

    const roomObj = rooms.get(created.room);
    assert.ok(roomObj);
    assert.ok(roomObj.viewer);
    roomObj.viewer._isAlive = false;
    roomObj.viewer._lastPingAt = Date.now() - heartbeatIntervalMs - 50;

    const viewerTwo = await connectClient();
    viewerTwo.send({ type: 'join-room', room: created.room });

    assert.deepEqual(await waitForMessage(host), { type: 'viewer-disconnected' });
    assert.deepEqual(await waitForMessage(viewerTwo), { type: 'joined-room', room: created.room });
    assert.deepEqual(await waitForMessage(host), { type: 'viewer-joined' });
  });
});

test('heartbeat sweep terminates stale sockets and frees viewer slot', async () => {
  await withServer(async ({ connectClient, rooms, runHeartbeatSweep, heartbeatIntervalMs }) => {
    const host = await connectClient();
    host.send({ type: 'create-room' });
    const created = await waitForMessage(host);

    const viewer = await connectClient();
    viewer.send({ type: 'join-room', room: created.room });
    assert.equal((await waitForMessage(viewer)).type, 'joined-room');
    assert.deepEqual(await waitForMessage(host), { type: 'viewer-joined' });

    const roomObj = rooms.get(created.room);
    assert.ok(roomObj);
    assert.ok(roomObj.viewer);

    roomObj.viewer._isAlive = false;
    roomObj.viewer._lastPingAt = Date.now() - heartbeatIntervalMs - 50;

    runHeartbeatSweep();

    assert.deepEqual(await waitForMessage(host), { type: 'viewer-disconnected' });
    await waitForClose(viewer);
    assert.equal(roomObj.viewer, null);
  }, { heartbeatIntervalMs: 5_000 });
});
