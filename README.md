# Watch Party

Self-hosted screen sharing app for watching movies/shows together remotely. One person shares their screen (with system audio), the other watches in a browser. No extensions, no third-party services.

Built with WebRTC for peer-to-peer streaming and WebSocket for signaling.

## Quick Start

```bash
# Generate self-signed SSL cert (required for screen sharing API)
openssl req -x509 -newkey rsa:2048 -keyout key.pem -out cert.pem -days 365 -nodes -subj "/CN=watchparty"

# Install and run
npm install
npm start
```

Server starts at `https://0.0.0.0:3000`. Both host and viewer must accept the self-signed certificate warning in their browser (Advanced → Proceed).

## How to Use

**Host (the person with the content):**
1. Open `https://localhost:3000` → "Host a Watch Party"
2. Click "Create Room" → get a 6-character room code
3. Click "Share Screen" → select the tab/window playing your content
4. **Important:** Enable "Share tab audio" / "Share system audio" when prompted — this is how the viewer hears the movie

**Viewer (the person watching remotely):**
1. Open `https://<host-ip>:3000` → "Join a Watch Party"
2. Enter the room code → stream starts automatically
3. Double-click video for fullscreen

Both sides have microphone toggle for voice chat and a text chat sidebar.

## Features

- **Screen + system audio** via `getDisplayMedia`
- **Two-way voice chat** (mic toggle on both sides)
- **Text chat** alongside the stream
- **Fullscreen** (button or double-click)
- **HTTPS** with self-signed cert (required for browser media APIs)
- **WebSocket heartbeat** — detects and evicts stale connections
- **Input validation** — message size limits, SDP/ICE validation, chat length caps
- **Autoplay handling** — click-to-play overlay if browser blocks autoplay
- **ICE candidate buffering** — handles the race between candidates and SDP exchange
- **Clean renegotiation** — adding/removing mic doesn't break the stream

## Architecture

```
┌─────────┐    WebSocket     ┌──────────┐    WebSocket     ┌─────────┐
│  Host   │◄──(signaling)──►│  Server  │◄──(signaling)──►│ Viewer  │
│ Browser │                  │ Node.js  │                  │ Browser │
└────┬────┘                  └──────────┘                  └────┬────┘
     │                                                          │
     └──────────────── WebRTC (peer-to-peer) ──────────────────┘
                     video + audio stream
```

- **Server** (`server.js`): Express static server + WebSocket signaling. Handles room creation, join, and relays WebRTC offers/answers/ICE candidates between peers. No media flows through the server.
- **Host** (`public/host.html`): Captures screen via `getDisplayMedia`, creates WebRTC peer connection, sends stream.
- **Viewer** (`public/viewer.html`): Receives WebRTC stream, plays in video element.

## Project Structure

```
├── server.js              # HTTPS + WebSocket signaling server
├── package.json
├── cert.pem / key.pem     # Self-signed TLS cert (generate yourself, gitignored)
├── public/
│   ├── index.html         # Landing page
│   ├── host.html          # Host — screen share + controls
│   ├── viewer.html        # Viewer — video player + controls
│   └── style.css          # Dark theme
└── test/
    └── server.test.js     # Signaling server tests (node:test)
```

## Configuration

| Env Variable | Default | Description |
|---|---|---|
| `PORT` | `3000` | Server port |

The server auto-detects `cert.pem`/`key.pem` in the project root. If missing, falls back to HTTP (screen sharing will only work on `localhost`).

## Tests

```bash
npm test
```

Uses Node.js built-in test runner (`node:test`). Tests cover room lifecycle, signaling relay, input validation, stale connection eviction, and heartbeat sweeps.

## Requirements

- Node.js 18+
- A browser that supports `getDisplayMedia` (Chrome, Edge, Firefox)
- HTTPS (self-signed cert is fine) — required by browser security for screen capture APIs

## Network Setup

Since this uses WebRTC with STUN (`stun:stun.l.google.com:19302`), it works across NATs as long as both peers can reach the STUN server. For same-LAN usage, no special config needed. For internet usage, ensure port 3000 is reachable on the host's static IP.
