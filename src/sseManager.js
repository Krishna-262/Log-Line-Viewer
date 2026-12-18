import crypto from 'node:crypto';

function formatSseEvent({ event, id, data, retry }) {
  const parts = [];
  if (Number.isInteger(retry) && retry >= 0) {
    parts.push(`retry: ${retry}`);
  }
  if (event) {
    parts.push(`event: ${event}`);
  }
  if (id !== undefined && id !== null) {
    parts.push(`id: ${id}`);
  }
  const serialized = typeof data === 'string' ? data : JSON.stringify(data);
  for (const line of serialized.split('\n')) {
    parts.push(`data: ${line}`);
  }
  return `${parts.join('\n')}\n\n`;
}

export class SseManager {
  #clients = new Map();
  #sseRetryMs;
  #heartbeatIntervalMs;
  #clientPingIntervalMs;
  #clientPingTimeoutMs;
  #staleCheckIntervalMs;
  #heartbeatTimer = null;
  #staleTimer = null;
  #evictedTotal = 0;

  constructor({
    sseRetryMs = 3000,
    heartbeatIntervalMs = 15000,
    clientPingIntervalMs = 10000,
    clientPingTimeoutMs = 30000,
    staleCheckIntervalMs = 5000,
  } = {}) {
    this.#sseRetryMs = sseRetryMs;
    this.#heartbeatIntervalMs = heartbeatIntervalMs;
    this.#clientPingIntervalMs = clientPingIntervalMs;
    this.#clientPingTimeoutMs = clientPingTimeoutMs;
    this.#staleCheckIntervalMs = staleCheckIntervalMs;
  }

  start() {
    if (!this.#heartbeatTimer) {
      this.#heartbeatTimer = setInterval(() => {
        this.#sendHeartbeats();
      }, this.#heartbeatIntervalMs);
      this.#heartbeatTimer.unref?.();
    }

    if (!this.#staleTimer) {
      this.#staleTimer = setInterval(() => {
        this.#evictStaleClients();
      }, this.#staleCheckIntervalMs);
      this.#staleTimer.unref?.();
    }
  }

  stop() {
    if (this.#heartbeatTimer) {
      clearInterval(this.#heartbeatTimer);
      this.#heartbeatTimer = null;
    }
    if (this.#staleTimer) {
      clearInterval(this.#staleTimer);
      this.#staleTimer = null;
    }

    for (const [id, client] of this.#clients.entries()) {
      this.#removeAndClose(id, client, false);
    }
  }

  addClient(req, res, snapshot) {
    const clientId = `c-${crypto.randomUUID().slice(0, 8)}`;
    const now = Date.now();

    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
      'X-Accel-Buffering': 'no',
    });
    res.flushHeaders?.();

    const client = {
      id: clientId,
      res,
      connectedAt: now,
      lastClientPingAt: now,
      lastHeartbeatAt: now,
    };

    this.#clients.set(clientId, client);

    const cleanup = () => {
      this.#clients.delete(clientId);
    };

    req.on('close', cleanup);
    req.on('error', cleanup);
    res.on('error', cleanup);

    const ok = this.#safeWrite(
      client,
      formatSseEvent({
        retry: this.#sseRetryMs,
        event: 'snapshot',
        id: snapshot.offset,
        data: {
          clientId,
          offset: snapshot.offset,
          pendingPartialBytes: snapshot.pendingPartialBytes,
          lines: snapshot.lines,
          pingIntervalMs: this.#clientPingIntervalMs,
          pingTimeoutMs: this.#clientPingTimeoutMs,
          timestamp: new Date(now).toISOString(),
        },
      })
    );

    if (!ok) {
      this.#removeAndClose(clientId, client, false);
      return null;
    }

    return clientId;
  }

  recordClientPing(clientId) {
    const client = this.#clients.get(clientId);
    if (!client) {
      return {
        found: false,
        clientId,
      };
    }

    const now = Date.now();
    client.lastClientPingAt = now;
    return {
      found: true,
      clientId,
      lastClientPingAt: new Date(now).toISOString(),
      pingTimeoutMs: this.#clientPingTimeoutMs,
    };
  }

  broadcastLog({ offset, pendingPartialBytes, addedCount, lines }) {
    const payload = formatSseEvent({
      event: 'log',
      id: offset,
      data: {
        offset,
        pendingPartialBytes,
        addedCount,
        lines,
        timestamp: new Date().toISOString(),
      },
    });

    let delivered = 0;
    for (const [id, client] of this.#clients.entries()) {
      if (this.#safeWrite(client, payload)) {
        delivered += 1;
      } else {
        this.#removeAndClose(id, client, false);
      }
    }
    return delivered;
  }

  getStats() {
    const now = Date.now();
    const clients = [];
    for (const client of this.#clients.values()) {
      clients.push({
        clientId: client.id,
        connectedAt: new Date(client.connectedAt).toISOString(),
        lastClientPingAt: new Date(client.lastClientPingAt).toISOString(),
        msSinceLastPing: now - client.lastClientPingAt,
      });
    }

    return {
      activeClients: this.#clients.size,
      evictedTotal: this.#evictedTotal,
      heartbeatIntervalMs: this.#heartbeatIntervalMs,
      clientPingIntervalMs: this.#clientPingIntervalMs,
      clientPingTimeoutMs: this.#clientPingTimeoutMs,
      clients,
    };
  }

  #sendHeartbeats() {
    const now = Date.now();
    const frame = formatSseEvent({
      event: 'ping',
      data: {
        serverTime: new Date(now).toISOString(),
        activeClients: this.#clients.size,
      },
    });

    for (const [id, client] of this.#clients.entries()) {
      if (this.#safeWrite(client, frame)) {
        client.lastHeartbeatAt = now;
      } else {
        this.#removeAndClose(id, client, false);
      }
    }
  }

  #evictStaleClients() {
    const now = Date.now();

    for (const [id, client] of this.#clients.entries()) {
      const idleMs = now - client.lastClientPingAt;
      if (idleMs > this.#clientPingTimeoutMs) {
        this.#evictedTotal += 1;
        this.#safeWrite(
          client,
          formatSseEvent({
            event: 'evicted',
            data: {
              clientId: id,
              reason: 'ping_timeout',
              idleMs,
              timeoutMs: this.#clientPingTimeoutMs,
              timestamp: new Date(now).toISOString(),
            },
          })
        );
        this.#removeAndClose(id, client, true);
      }
    }
  }

  #safeWrite(client, chunk) {
    if (client.res.writableEnded || client.res.destroyed) {
      return false;
    }
    try {
      client.res.write(chunk);
      return true;
    } catch {
      return false;
    }
  }

  #removeAndClose(id, client, endStream) {
    this.#clients.delete(id);
    if (endStream && !client.res.writableEnded && !client.res.destroyed) {
      try {
        client.res.end();
      } catch {
        // Ignore errors when closing an already dropped socket.
      }
    }
  }
}
