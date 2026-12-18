import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT_DIR = path.resolve(__dirname, '..');

function parsePositiveInt(value, fallback) {
  const parsed = Number.parseInt(value, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

export const config = {
  port: parsePositiveInt(process.env.PORT, 3000),
  host: process.env.HOST || '127.0.0.1',
  dataDir: path.resolve(process.env.DATA_DIR || path.join(ROOT_DIR, 'data')),
  logFile: path.resolve(
    process.env.LOG_FILE || path.join(process.env.DATA_DIR || path.join(ROOT_DIR, 'data'), 'app.log')
  ),
  offsetFile: path.resolve(
    process.env.OFFSET_FILE ||
      path.join(process.env.DATA_DIR || path.join(ROOT_DIR, 'data'), 'offset.state')
  ),
  publicDir: path.join(ROOT_DIR, 'public'),
  tailLines: parsePositiveInt(process.env.TAIL_LINES, 10),
  sseRetryMs: parsePositiveInt(process.env.SSE_RETRY_MS, 3000),
  heartbeatIntervalMs: parsePositiveInt(process.env.HEARTBEAT_INTERVAL_MS, 15000),
  clientPingIntervalMs: parsePositiveInt(process.env.CLIENT_PING_INTERVAL_MS, 10000),
  clientPingTimeoutMs: parsePositiveInt(process.env.CLIENT_PING_TIMEOUT_MS, 30000),
  staleCheckIntervalMs: parsePositiveInt(process.env.STALE_CHECK_INTERVAL_MS, 5000),
  maxBodyBytes: parsePositiveInt(process.env.MAX_BODY_BYTES, 1024 * 1024),
  tailChunkBytes: 64 * 1024,
};
