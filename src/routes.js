import fs from 'node:fs/promises';
import path from 'node:path';

function sendJson(res, statusCode, body) {
  const payload = JSON.stringify(body);
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(payload),
    'Cache-Control': 'no-store',
  });
  res.end(payload);
}

class HttpError extends Error {
  constructor(statusCode, message) {
    super(message);
    this.statusCode = statusCode;
  }
}

async function readRequestBody(req, maxBytes) {
  const chunks = [];
  let total = 0;

  for await (const chunk of req) {
    total += chunk.length;
    if (total > maxBytes) {
      throw new HttpError(413, `Payload exceeds maximum size of ${maxBytes} bytes`);
    }
    chunks.push(chunk);
  }

  return Buffer.concat(chunks);
}

function parseLogWriteRequest(rawBody, contentType, url, pendingPartialBytes = 0) {
  const queryRaw = url.searchParams.get('raw') === 'true';

  if (contentType.includes('application/json')) {
    let parsed;
    try {
      parsed = JSON.parse(rawBody.toString('utf8'));
    } catch {
      throw new HttpError(400, 'Invalid JSON payload');
    }

    if (!parsed || typeof parsed !== 'object') {
      throw new HttpError(400, 'JSON body must be an object');
    }

    const raw = Boolean(parsed.raw) || queryRaw;

    if (typeof parsed.line === 'string') {
      if (parsed.line.trim().length === 0) {
        throw new HttpError(400, 'Log line must not be empty');
      }
      return { payload: parsed.line, raw };
    }
    if (typeof parsed.chunk === 'string') {
      const chunkRaw = queryRaw || (parsed.raw === undefined ? true : Boolean(parsed.raw));
      if (parsed.chunk.length === 0) {
        throw new HttpError(400, 'Log chunk must not be empty');
      }
      if (!chunkRaw && parsed.chunk.trim().length === 0) {
        throw new HttpError(400, 'Log chunk must not be empty');
      }
      if (
        chunkRaw &&
        parsed.chunk.trim().length === 0 &&
        parsed.chunk.includes('\n') &&
        pendingPartialBytes === 0
      ) {
        throw new HttpError(400, 'Log line must not be empty');
      }
      return { payload: parsed.chunk, raw: chunkRaw };
    }
    if (Array.isArray(parsed.lines)) {
      if (parsed.lines.length === 0) {
        throw new HttpError(400, '"lines" must contain at least one log line');
      }
      if (!parsed.lines.every((item) => typeof item === 'string')) {
        throw new HttpError(400, '"lines" must be an array of strings');
      }
      if (parsed.lines.some((item) => item.trim().length === 0)) {
        throw new HttpError(400, '"lines" must not contain empty log lines');
      }
      return { payload: parsed.lines.join('\n'), raw };
    }

    throw new HttpError(400, 'Provide "line" (string), "lines" (string[]), or "chunk" (string)');
  }

  if (rawBody.length === 0) {
    throw new HttpError(400, 'Log line must not be empty');
  }

  const text = rawBody.toString('utf8');
  if (!queryRaw && text.trim().length === 0) {
    throw new HttpError(400, 'Log line must not be empty');
  }
  if (queryRaw && text.trim().length === 0 && text.includes('\n') && pendingPartialBytes === 0) {
    throw new HttpError(400, 'Log line must not be empty');
  }

  return {
    payload: rawBody,
    raw: queryRaw,
  };
}

export function createRequestHandler({ config, logStore, sseManager }) {
  const indexHtmlPath = path.join(config.publicDir, 'index.html');

  return async function handleRequest(req, res) {
    const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
    const { pathname } = url;
    const method = (req.method || 'GET').toUpperCase();

    try {
      if (method === 'GET' && (pathname === '/' || pathname === '/index.html')) {
        const html = await fs.readFile(indexHtmlPath);
        res.writeHead(200, {
          'Content-Type': 'text/html; charset=utf-8',
          'Content-Length': html.length,
          'Cache-Control': 'no-cache',
        });
        res.end(html);
        return;
      }

      if (method === 'GET' && pathname === '/api/logs/stream') {
        sseManager.addClient(req, res, logStore.getSnapshot());
        return;
      }

      if (method === 'POST' && pathname === '/api/logs') {
        const contentType = String(req.headers['content-type'] || '').toLowerCase();
        const rawBody = await readRequestBody(req, config.maxBodyBytes);
        const { pendingPartialBytes } = logStore.getStatus();
        const { payload, raw } = parseLogWriteRequest(
          rawBody,
          contentType,
          url,
          pendingPartialBytes
        );

        const result = await logStore.append(payload, { raw });
        let deliveredToClients = 0;

        if (result.addedCount > 0) {
          deliveredToClients = sseManager.broadcastLog(result);
        }

        sendJson(res, 201, {
          ok: true,
          bytesWritten: result.bytesWritten,
          addedCount: result.addedCount,
          offset: result.offset,
          fileSize: result.fileSize,
          pendingPartialBytes: result.pendingPartialBytes,
          lines: result.lines,
          deliveredToClients,
        });
        return;
      }

      if (method === 'GET' && pathname === '/api/ping') {
        const clientId = url.searchParams.get('clientId');
        const serverTime = new Date().toISOString();

        if (!clientId) {
          sendJson(res, 200, { ok: true, serverTime });
          return;
        }

        const pingResult = sseManager.recordClientPing(clientId);
        if (!pingResult.found) {
          sendJson(res, 404, {
            ok: false,
            serverTime,
            clientId,
            active: false,
            error: 'Client not active or already evicted',
          });
          return;
        }

        sendJson(res, 200, {
          ok: true,
          serverTime,
          clientId: pingResult.clientId,
          active: true,
          lastClientPingAt: pingResult.lastClientPingAt,
          pingTimeoutMs: pingResult.pingTimeoutMs,
        });
        return;
      }

      if (method === 'GET' && pathname === '/api/health') {
        sendJson(res, 200, {
          status: 'ok',
          uptimeSec: Math.round(process.uptime()),
          timestamp: new Date().toISOString(),
          log: logStore.getStatus(),
          sse: sseManager.getStats(),
        });
        return;
      }

      sendJson(res, 404, { ok: false, error: 'Not found' });
    } catch (err) {
      if (err instanceof HttpError) {
        sendJson(res, err.statusCode, { ok: false, error: err.message });
        return;
      }
      console.error('Unhandled request error:', err);
      if (!res.headersSent) {
        sendJson(res, 500, { ok: false, error: 'Internal server error' });
      } else {
        res.end();
      }
    }
  };
}
