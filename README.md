# Log-Line-Viewer

A real-time, multi-client log viewer built with zero-dependency Node.js (`>= 18`). An external application appends logs through the write API, the server tracks the **committed byte offset** strictly on complete newline-terminated lines (`\n`) so clients never receive partial/broken lines, and the **last 10 complete lines** are broadcast to all active clients over **Server-Sent Events (SSE)**.

## Features

- **Single-writer serialized append (`POST /api/logs`)**: Async write queue prevents concurrent requests from interleaving bytes mid-line.
- **Byte-offset tracking & partial-line protection**: Scans newly written bytes as raw `Buffer`s for `\n` (`0x0A`) so split UTF-8 sequences and incomplete chunks remain uncommitted (`pendingPartialBytes`) until a terminating `\n` arrives.
- **Persistent offset recovery**: Atomically persists the latest committed byte offset to `data/offset.state` and uses a bounded reverse-chunk tail scan on startup (and recovers cleanly if the log file was truncated).
- **Empty-line validation**: Rejects empty or whitespace-only log payloads with `400 Bad Request` (while still permitting raw `"\n"` to terminate an existing pending partial chunk).
- **Multi-client SSE broadcasting (`GET /api/logs/stream`)**: Immediately sends a `snapshot` of the last 10 complete lines up to the recorded byte offset, streams `log` updates on each committed line, includes `retry: 3000` for automatic reconnect after dropped connections, and emits periodic `ping` heartbeats.
- **Client keep-alive & stale-client eviction (`GET /api/ping`)**: Clients call `/api/ping?clientId=<id>` periodically; if a client stops pinging past the configured timeout, the server emits `evicted`, removes it from the active registry, closes its stream, and sends no further events to it.
- **Health diagnostics (`GET /api/health`)**: Reports uptime, log file size, committed offset, pending partial bytes, active client count, eviction count, and per-client idle times.
- **Minimal web UI (`public/index.html`)**: Live multi-tab test dashboard showing the last 10 lines, byte offset, pending bytes, active clients, **Pause/Resume Ping**, **Reconnect**, **Health Check**, and controls to test both complete lines and partial chunks.

## Architecture

```text
External App ──(POST /api/logs)──▶ Serialized Write Queue
                                          │
                                          ▼
                                     data/app.log
                                          │
                          (commit bytes <= last '\n')
                                          ▼
                        Offset Tracker (data/offset.state)
                         + Ring Buffer (last 10 lines)
                                          │
                                          ▼
                         SSE Manager (active clients map)
                         ├── event: snapshot / log / ping / evicted
                         └── stale client reaper (ping timeout)
                                          │
                  ┌───────────────────────┼───────────────────────┐
                  ▼                       ▼                       ▼
              Client 1                Client 2                Client N
                  └───────(GET /api/ping?clientId=...)────────────┘
```

## Quick Start

Requires **Node.js 18+**. No `npm install` needed.

```bash
npm start
```

Open `http://127.0.0.1:3000` in one or more browser tabs to watch updates across multiple clients.

### Run Verification Tests

```bash
npm test
```

The test suite (`tests/verify.js`) verifies initial snapshots, `retry: 3000`, empty-line validation (`400`), the 10-line sliding window, partial/broken-line protection, multi-byte UTF-8 chunks split across writes, server heartbeats, stale-client eviction, concurrent API writes, `/api/health`, and restart offset recovery.

## API Reference

| Method | Endpoint | Description |
| --- | --- | --- |
| `POST` | `/api/logs` | Append a complete line (`{ "line": "..." }`), batch (`{ "lines": ["..."] }`), raw chunk (`{ "chunk": "...", "raw": true }`), or `text/plain` (`?raw=true`). |
| `GET` | `/api/logs/stream` | Open an SSE stream. Events: `snapshot`, `log`, `ping`, `evicted`. |
| `GET` | `/api/ping` | Server liveness check. Pass `?clientId=<id>` to refresh that client's keep-alive timestamp (`200` if active, `404` if evicted/unknown). |
| `GET` | `/api/health` | Full server, log-offset, and SSE client diagnostics. |

### Examples

Append a log line:

```bash
curl -X POST http://127.0.0.1:3000/api/logs \
  -H "Content-Type: application/json" \
  -d '{"line": "INFO server started"}'
```

Simulate a partial write followed by completion:

```bash
# Pending partial bytes increase; no SSE event is sent yet
curl -X POST http://127.0.0.1:3000/api/logs \
  -H "Content-Type: application/json" \
  -d '{"chunk": "INFO half-", "raw": true}'

# Commits "INFO half-written" and broadcasts the last 10 lines
curl -X POST http://127.0.0.1:3000/api/logs \
  -H "Content-Type: application/json" \
  -d '{"chunk": "written\n", "raw": true}'
```

Stream events from the terminal:

```bash
curl -N http://127.0.0.1:3000/api/logs/stream
```

Check health:

```bash
curl http://127.0.0.1:3000/api/health
```

## Configuration

All settings can be overridden via environment variables:

| Variable | Default | Description |
| --- | --- | --- |
| `PORT` | `3000` | HTTP port |
| `HOST` | `0.0.0.0` | Bind host (use `0.0.0.0` for cloud hosts like Render; override to `127.0.0.1` for loopback-only) |
| `DATA_DIR` | `./data` | Directory for log file and offset state |
| `LOG_FILE` | `./data/app.log` | Path to server log file |
| `OFFSET_FILE` | `./data/offset.state` | Persisted committed byte offset file |
| `TAIL_LINES` | `10` | Number of trailing complete lines to keep & emit |
| `SSE_RETRY_MS` | `3000` | SSE client reconnect delay (ms) sent in `retry:` |
| `HEARTBEAT_INTERVAL_MS` | `15000` | Server-to-client SSE `ping` interval (ms) |
| `CLIENT_PING_INTERVAL_MS` | `10000` | Recommended client `/api/ping` interval (ms) |
| `CLIENT_PING_TIMEOUT_MS` | `30000` | Idle time (ms) without client ping before eviction |
| `STALE_CHECK_INTERVAL_MS` | `5000` | How often the server checks for stale clients (ms) |
| `MAX_BODY_BYTES` | `1048576` | Max `POST /api/logs` body size (1 MiB) |

## Project Structure

```text
├── package.json
├── public/
│   └── index.html         # Minimal multi-tab live viewer UI
├── src/
│   ├── config.js          # Environment-backed configuration
│   ├── logStore.js        # Byte-offset tracking, reverse tail, write mutex
│   ├── sseManager.js      # Client registry, broadcast, heartbeat, eviction
│   ├── routes.js          # HTTP routes & empty-line validation
│   └── server.js          # Server bootstrap & graceful shutdown
└── tests/
    └── verify.js          # End-to-end verification script
```

> **Note:** Runtime files under `data/` (`app.log` and `offset.state`) are created automatically on startup and ignored by git.
