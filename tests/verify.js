import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import { createLogViewerServer } from '../src/server.js';

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function openSseClient(baseUrl) {
  const events = [];
  const waiters = [];
  let retry = null;
  let closed = false;
  let buffer = '';

  const notify = () => {
    while (waiters.length > 0) {
      const waiter = waiters[0];
      const idx = events.findIndex(waiter.predicate);
      if (idx !== -1) {
        waiters.shift();
        waiter.resolve(events[idx]);
      } else {
        break;
      }
    }
  };

  const req = http.get(`${baseUrl}/api/logs/stream`, (res) => {
    assert.equal(res.statusCode, 200);
    assert.match(res.headers['content-type'] || '', /text\/event-stream/);

    res.on('data', (chunk) => {
      buffer += chunk.toString('utf8');
      let sep;
      while ((sep = buffer.indexOf('\n\n')) !== -1) {
        const block = buffer.slice(0, sep);
        buffer = buffer.slice(sep + 2);

        let event = 'message';
        let id = null;
        const dataLines = [];

        for (const line of block.split('\n')) {
          if (line.startsWith('retry:')) {
            retry = Number.parseInt(line.slice(6).trim(), 10);
          } else if (line.startsWith('event:')) {
            event = line.slice(6).trim();
          } else if (line.startsWith('id:')) {
            id = line.slice(3).trim();
          } else if (line.startsWith('data:')) {
            dataLines.push(line.slice(5).trimStart());
          }
        }

        if (dataLines.length > 0) {
          const rawData = dataLines.join('\n');
          let data = rawData;
          try {
            data = JSON.parse(rawData);
          } catch {
            // Keep raw text if not JSON.
          }
          events.push({ event, id, data });
          notify();
        }
      }
    });

    res.on('end', () => {
      closed = true;
    });
  });

  req.on('error', (err) => {
    closed = true;
    while (waiters.length > 0) {
      const waiter = waiters.shift();
      waiter.reject?.(err);
    }
  });

  return {
    events,
    get retry() {
      return retry;
    },
    get closed() {
      return closed;
    },
    waitFor(predicate, timeoutMs = 4000) {
      const existing = events.find(predicate);
      if (existing) return Promise.resolve(existing);

      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          const idx = waiters.indexOf(entry);
          if (idx !== -1) waiters.splice(idx, 1);
          reject(new Error(`Timed out waiting for SSE event after ${timeoutMs}ms`));
        }, timeoutMs);

        const entry = {
          predicate,
          resolve: (value) => {
            clearTimeout(timer);
            resolve(value);
          },
          reject: (err) => {
            clearTimeout(timer);
            reject(err);
          },
        };
        waiters.push(entry);
      });
    },
    close() {
      closed = true;
      req.destroy();
    },
  };
}

async function run() {
  const tmpDir = await fs.mkdtemp(path.join(os.tmpdir(), 'log-viewer-test-'));
  const logFile = path.join(tmpDir, 'app.log');
  const offsetFile = path.join(tmpDir, 'offset.state');

  let app = await createLogViewerServer({
    port: 0,
    host: '127.0.0.1',
    dataDir: tmpDir,
    logFile,
    offsetFile,
    heartbeatIntervalMs: 250,
    clientPingIntervalMs: 200,
    clientPingTimeoutMs: 600,
    staleCheckIntervalMs: 120,
  });

  await new Promise((resolve) => app.server.listen(0, '127.0.0.1', resolve));
  const { port } = app.server.address();
  const baseUrl = `http://127.0.0.1:${port}`;

  const postLog = async (body, { raw = false } = {}) => {
    const isBuffer = Buffer.isBuffer(body);
    const res = await fetch(`${baseUrl}/api/logs${raw && isBuffer ? '?raw=true' : ''}`, {
      method: 'POST',
      headers: {
        'Content-Type': isBuffer ? 'text/plain' : 'application/json',
      },
      body: isBuffer ? body : JSON.stringify(body),
    });
    const json = await res.json();
    return { status: res.status, json };
  };

  try {
    // 1. Open 2 clients and verify initial snapshot + retry directive
    const c1 = openSseClient(baseUrl);
    const c2 = openSseClient(baseUrl);
    const snap1 = await c1.waitFor((e) => e.event === 'snapshot');
    const snap2 = await c2.waitFor((e) => e.event === 'snapshot');

    assert.equal(c1.retry, 3000);
    assert.deepEqual(snap1.data.lines, []);
    assert.equal(snap1.data.offset, 0);
    const c1Id = snap1.data.clientId;
    const c2Id = snap2.data.clientId;
    assert.notEqual(c1Id, c2Id);

    // Keep c1 alive via periodic /api/ping while letting c2 go stale later
    let keepC1Alive = true;
    const c1Pinger = setInterval(() => {
      if (keepC1Alive) {
        fetch(`${baseUrl}/api/ping?clientId=${c1Id}`).catch(() => {});
      }
    }, 150);

    // 1b. Reject empty / whitespace-only log payloads with HTTP 400
    for (const invalidBody of [
      { line: '' },
      { line: '   \t\r\n  ' },
      { lines: [] },
      { lines: ['valid-line', '   '] },
      { chunk: '' },
      { chunk: '\n', raw: true },
      { chunk: '   ', raw: false },
    ]) {
      const { status, json } = await postLog(invalidBody);
      assert.equal(status, 400, `Expected 400 for ${JSON.stringify(invalidBody)}`);
      assert.equal(json.ok, false);
    }
    const emptyPlain = await postLog(Buffer.from('   \n', 'utf8'));
    assert.equal(emptyPlain.status, 400);
    assert.equal(emptyPlain.json.ok, false);

    // 2. Write 15 lines; verify sliding window keeps strictly last 10 lines
    for (let i = 1; i <= 15; i += 1) {
      const { status, json } = await postLog({ line: `line-${i}` });
      assert.equal(status, 201);
      assert.equal(json.addedCount, 1);
      assert.equal(json.pendingPartialBytes, 0);
    }

    const expectedLast10 = Array.from({ length: 10 }, (_, idx) => `line-${idx + 6}`);
    const last15EventC1 = await c1.waitFor(
      (e) => e.event === 'log' && e.data.lines.at(-1) === 'line-15'
    );
    const last15EventC2 = await c2.waitFor(
      (e) => e.event === 'log' && e.data.lines.at(-1) === 'line-15'
    );
    assert.deepEqual(last15EventC1.data.lines, expectedLast10);
    assert.deepEqual(last15EventC2.data.lines, expectedLast10);
    const offsetBeforePartial = last15EventC1.data.offset;

    // 3. New 3rd client immediately receives last 10 lines in snapshot
    const c3 = openSseClient(baseUrl);
    const snap3 = await c3.waitFor((e) => e.event === 'snapshot');
    assert.deepEqual(snap3.data.lines, expectedLast10);
    assert.equal(snap3.data.offset, offsetBeforePartial);
    const c3Id = snap3.data.clientId;
    const c3Pinger = setInterval(() => {
      fetch(`${baseUrl}/api/ping?clientId=${c3Id}`).catch(() => {});
    }, 150);

    // 4. Partial / broken line MUST NOT advance offset or emit SSE event
    const eventsBeforePartial = c1.events.filter((e) => e.event === 'log').length;
    const partialRes = await postLog({ chunk: 'partial-hello ', raw: true });
    assert.equal(partialRes.status, 201);
    assert.equal(partialRes.json.addedCount, 0);
    assert.equal(partialRes.json.offset, offsetBeforePartial);
    assert.equal(partialRes.json.pendingPartialBytes, Buffer.byteLength('partial-hello '));

    await sleep(150);
    const eventsAfterPartial = c1.events.filter((e) => e.event === 'log').length;
    assert.equal(eventsAfterPartial, eventsBeforePartial);

    // Complete the partial line with trailing '\n'
    const completeRes = await postLog({ chunk: 'world\n', raw: true });
    assert.equal(completeRes.status, 201);
    assert.equal(completeRes.json.addedCount, 1);
    assert.equal(completeRes.json.pendingPartialBytes, 0);

    const completedEv = await c1.waitFor(
      (e) => e.event === 'log' && e.data.lines.at(-1) === 'partial-hello world'
    );
    assert.equal(
      completedEv.data.offset,
      offsetBeforePartial + Buffer.byteLength('partial-hello world\n')
    );

    // Raw '\n' alone IS allowed when completing an active partial chunk
    const p2 = await postLog({ chunk: 'needs-newline', raw: true });
    assert.equal(p2.status, 201);
    assert.equal(p2.json.addedCount, 0);
    const p2Done = await postLog({ chunk: '\n', raw: true });
    assert.equal(p2Done.status, 201);
    assert.equal(p2Done.json.addedCount, 1);
    assert.equal(p2Done.json.lines.at(-1), 'needs-newline');

    // 5. Split multi-byte UTF-8 sequence across raw chunks
    const utf8Line = Buffer.from('rocket 🚀 done\n', 'utf8');
    const splitPoint = utf8Line.indexOf(Buffer.from([0xf0])) + 2;
    const partA = await postLog(utf8Line.subarray(0, splitPoint), { raw: true });
    assert.equal(partA.json.addedCount, 0);
    assert.ok(partA.json.pendingPartialBytes > 0);
    const partB = await postLog(utf8Line.subarray(splitPoint), { raw: true });
    assert.equal(partB.json.addedCount, 1);
    assert.equal(partB.json.pendingPartialBytes, 0);
    assert.equal(partB.json.lines.at(-1), 'rocket 🚀 done');

    // 6. Verify heartbeat event fires
    const hb = await c1.waitFor((e) => e.event === 'ping');
    assert.ok(hb.data.serverTime);

    // 7. Verify stale client eviction (c2 stopped pinging; c1 & c3 stay active)
    const evictedEv = await c2.waitFor((e) => e.event === 'evicted', 2500);
    assert.equal(evictedEv.data.clientId, c2Id);
    assert.equal(evictedEv.data.reason, 'ping_timeout');

    const stalePingRes = await fetch(`${baseUrl}/api/ping?clientId=${c2Id}`);
    assert.equal(stalePingRes.status, 404);
    const stalePingJson = await stalePingRes.json();
    assert.equal(stalePingJson.active, false);

    // Post another line -> delivered to c1 and c3 only (2 clients, NOT evicted c2)
    const afterEvictWrite = await postLog({ line: 'after-eviction' });
    assert.equal(afterEvictWrite.json.deliveredToClients, 2);

    // 8. Concurrent API writes (10 simultaneous requests)
    const concurrentWrites = await Promise.all(
      Array.from({ length: 10 }, (_, idx) => postLog({ line: `concurrent-${idx}` }))
    );
    assert.ok(concurrentWrites.every((w) => w.status === 201 && w.json.addedCount === 1));
    const latestWrite = await postLog({ line: 'concurrent-done' });
    assert.equal(latestWrite.json.lines.length, 10);
    assert.equal(latestWrite.json.lines.at(-1), 'concurrent-done');

    // 9. Verify health endpoint
    const healthRes = await fetch(`${baseUrl}/api/health`);
    assert.equal(healthRes.status, 200);
    const health = await healthRes.json();
    assert.equal(health.status, 'ok');
    assert.equal(health.sse.activeClients, 2);
    assert.equal(health.sse.evictedTotal, 1);
    assert.equal(health.log.pendingPartialBytes, 0);
    assert.equal(health.log.committedOffset, health.log.fileSize);

    // 10. Write an incomplete trailing chunk, restart server, verify recovery
    await postLog({ chunk: 'uncommitted-before-restart', raw: true });
    const preRestartOffset = (await (await fetch(`${baseUrl}/api/health`)).json()).log
      .committedOffset;

    keepC1Alive = false;
    clearInterval(c1Pinger);
    clearInterval(c3Pinger);
    c1.close();
    c2.close();
    c3.close();
    await app.close();

    app = await createLogViewerServer({
      port: 0,
      host: '127.0.0.1',
      dataDir: tmpDir,
      logFile,
      offsetFile,
    });
    const recovered = app.logStore.getSnapshot();
    assert.equal(recovered.offset, preRestartOffset);
    assert.equal(recovered.pendingPartialBytes, Buffer.byteLength('uncommitted-before-restart'));
    assert.equal(recovered.lines.at(-1), 'concurrent-done');
    assert.ok(!recovered.lines.includes('uncommitted-before-restart'));

    console.log('ALL VERIFICATION CHECKS PASSED');
  } finally {
    await app.close();
    await fs.rm(tmpDir, { recursive: true, force: true });
  }
}

run().catch((err) => {
  console.error('VERIFICATION FAILED:', err);
  process.exit(1);
});
