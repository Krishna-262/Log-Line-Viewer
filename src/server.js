import http from 'node:http';
import { pathToFileURL } from 'node:url';
import { config as defaultConfig } from './config.js';
import { LogStore } from './logStore.js';
import { SseManager } from './sseManager.js';
import { createRequestHandler } from './routes.js';

export async function createLogViewerServer(overrides = {}) {
  const config = { ...defaultConfig, ...overrides };

  const logStore = new LogStore({
    logFile: config.logFile,
    offsetFile: config.offsetFile,
    tailLines: config.tailLines,
    tailChunkBytes: config.tailChunkBytes,
  });
  await logStore.init();

  const sseManager = new SseManager({
    sseRetryMs: config.sseRetryMs,
    heartbeatIntervalMs: config.heartbeatIntervalMs,
    clientPingIntervalMs: config.clientPingIntervalMs,
    clientPingTimeoutMs: config.clientPingTimeoutMs,
    staleCheckIntervalMs: config.staleCheckIntervalMs,
  });
  sseManager.start();

  const handler = createRequestHandler({ config, logStore, sseManager });
  const server = http.createServer(handler);

  async function close() {
    sseManager.stop();
    if (!server.listening) return;
    await new Promise((resolve, reject) => {
      server.close((err) => (err ? reject(err) : resolve()));
    });
  }

  return { server, config, logStore, sseManager, close };
}

async function main() {
  const app = await createLogViewerServer();

  app.server.listen(app.config.port, app.config.host, () => {
    console.log(
      `Log Viewer running at http://${app.config.host}:${app.config.port} (log: ${app.config.logFile}, offset: ${app.logStore.getSnapshot().offset})`
    );
  });

  const shutdown = async (signal) => {
    console.log(`\nReceived ${signal}, shutting down...`);
    try {
      await app.close();
      process.exit(0);
    } catch (err) {
      console.error('Error during shutdown:', err);
      process.exit(1);
    }
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

const isEntrypoint =
  process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href;

if (isEntrypoint) {
  main().catch((err) => {
    console.error('Failed to start Log Viewer:', err);
    process.exit(1);
  });
}
