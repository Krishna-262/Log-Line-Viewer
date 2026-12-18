import fs from 'node:fs/promises';
import path from 'node:path';

const NEWLINE_BYTE = 0x0a;
const CR_BYTE = 0x0d;

function stripTrailingCr(buf) {
  if (buf.length > 0 && buf[buf.length - 1] === CR_BYTE) {
    return buf.subarray(0, buf.length - 1);
  }
  return buf;
}

function splitCompleteLines(buffer) {
  const lines = [];
  let start = 0;

  for (let i = 0; i < buffer.length; i += 1) {
    if (buffer[i] === NEWLINE_BYTE) {
      lines.push(stripTrailingCr(buffer.subarray(start, i)).toString('utf8'));
      start = i + 1;
    }
  }

  return {
    lines,
    consumedBytes: start,
  };
}

async function readRange(fh, start, length) {
  if (length <= 0) return Buffer.alloc(0);
  const buffer = Buffer.allocUnsafe(length);
  let bytesReadTotal = 0;

  while (bytesReadTotal < length) {
    const { bytesRead } = await fh.read(
      buffer,
      bytesReadTotal,
      length - bytesReadTotal,
      start + bytesReadTotal
    );
    if (bytesRead === 0) break;
    bytesReadTotal += bytesRead;
  }

  return bytesReadTotal === length ? buffer : buffer.subarray(0, bytesReadTotal);
}

async function findLastNewlineOffset(fh, fileSize, chunkBytes) {
  let cursor = fileSize;

  while (cursor > 0) {
    const start = Math.max(0, cursor - chunkBytes);
    const chunk = await readRange(fh, start, cursor - start);
    const idx = chunk.lastIndexOf(NEWLINE_BYTE);
    if (idx !== -1) {
      return start + idx + 1;
    }
    cursor = start;
  }

  return 0;
}

async function readLastCompleteLines(fh, endOffset, count, chunkBytes) {
  if (endOffset <= 0 || count <= 0) return [];

  const chunks = [];
  let cursor = endOffset;
  let newlineCount = 0;

  // The byte right before endOffset is the trailing '\n' of the last complete line.
  // To collect `count` lines, walk backward until we see `count + 1` newlines or hit BOF.
  while (cursor > 0 && newlineCount < count + 1) {
    const start = Math.max(0, cursor - chunkBytes);
    const chunk = await readRange(fh, start, cursor - start);
    chunks.push(chunk);

    for (let i = chunk.length - 1; i >= 0; i -= 1) {
      if (chunk[i] === NEWLINE_BYTE) {
        newlineCount += 1;
      }
    }

    cursor = start;
  }

  chunks.reverse();
  const combined = Buffer.concat(chunks);
  const { lines } = splitCompleteLines(combined);
  return lines.slice(-count);
}

export class LogStore {
  #logFile;
  #offsetFile;
  #tailLines;
  #chunkBytes;
  #committedOffset = 0;
  #fileSize = 0;
  #lastLines = [];
  #writeQueue = Promise.resolve();

  constructor({ logFile, offsetFile, tailLines = 10, tailChunkBytes = 64 * 1024 }) {
    this.#logFile = logFile;
    this.#offsetFile = offsetFile;
    this.#tailLines = tailLines;
    this.#chunkBytes = tailChunkBytes;
  }

  async init() {
    await fs.mkdir(path.dirname(this.#logFile), { recursive: true });
    await fs.mkdir(path.dirname(this.#offsetFile), { recursive: true });

    const fh = await fs.open(this.#logFile, 'a+');
    try {
      const stat = await fh.stat();
      this.#fileSize = stat.size;

      const persistedOffset = await this.#loadPersistedOffset();
      const latestCompleteOffset = await findLastNewlineOffset(fh, this.#fileSize, this.#chunkBytes);

      if (persistedOffset !== null && persistedOffset <= this.#fileSize) {
        // Recover cleanly to the latest complete newline boundary on disk.
        this.#committedOffset = Math.max(0, latestCompleteOffset);
      } else {
        // Missing, invalid, or truncated log file -> rebuild from disk state.
        this.#committedOffset = latestCompleteOffset;
      }

      this.#lastLines = await readLastCompleteLines(
        fh,
        this.#committedOffset,
        this.#tailLines,
        this.#chunkBytes
      );

      await this.#persistOffset();
    } finally {
      await fh.close();
    }
  }

  append(payload, { raw = false } = {}) {
    const task = async () => this.#appendSerialized(payload, raw);
    const result = this.#writeQueue.then(task, task);
    this.#writeQueue = result.catch(() => {});
    return result;
  }

  getSnapshot() {
    return {
      offset: this.#committedOffset,
      fileSize: this.#fileSize,
      pendingPartialBytes: Math.max(0, this.#fileSize - this.#committedOffset),
      lines: [...this.#lastLines],
    };
  }

  getStatus() {
    return {
      logFile: this.#logFile,
      offsetFile: this.#offsetFile,
      fileSize: this.#fileSize,
      committedOffset: this.#committedOffset,
      pendingPartialBytes: Math.max(0, this.#fileSize - this.#committedOffset),
      bufferedLineCount: this.#lastLines.length,
      tailLimit: this.#tailLines,
    };
  }

  async #appendSerialized(payload, raw) {
    const data = this.#normalizePayload(payload, raw);
    if (data.length === 0) {
      return {
        bytesWritten: 0,
        addedCount: 0,
        ...this.getSnapshot(),
      };
    }

    const fh = await fs.open(this.#logFile, 'a+');
    let addedLines = [];

    try {
      const statBefore = await fh.stat();
      if (statBefore.size < this.#committedOffset) {
        // Log file was truncated externally; reset tracking cleanly.
        this.#committedOffset = await findLastNewlineOffset(fh, statBefore.size, this.#chunkBytes);
        this.#lastLines = await readLastCompleteLines(
          fh,
          this.#committedOffset,
          this.#tailLines,
          this.#chunkBytes
        );
      }

      await fh.write(data, 0, data.length);
      await fh.datasync();

      const statAfter = await fh.stat();
      this.#fileSize = statAfter.size;

      // Read raw bytes from last committed offset so split UTF-8 or partial lines stay intact.
      const pendingLength = this.#fileSize - this.#committedOffset;
      const pendingBuffer = await readRange(fh, this.#committedOffset, pendingLength);
      const { lines, consumedBytes } = splitCompleteLines(pendingBuffer);

      if (consumedBytes > 0) {
        addedLines = lines;
        this.#committedOffset += consumedBytes;
        this.#lastLines = [...this.#lastLines, ...lines].slice(-this.#tailLines);
        await this.#persistOffset();
      }
    } finally {
      await fh.close();
    }

    return {
      bytesWritten: data.length,
      addedCount: addedLines.length,
      addedLines,
      ...this.getSnapshot(),
    };
  }

  #normalizePayload(payload, raw) {
    if (Buffer.isBuffer(payload)) {
      if (raw || payload.length === 0 || payload[payload.length - 1] === NEWLINE_BYTE) {
        return payload;
      }
      return Buffer.concat([payload, Buffer.from([NEWLINE_BYTE])]);
    }

    const text = String(payload);
    if (text.length === 0) return Buffer.alloc(0);

    if (raw) {
      return Buffer.from(text, 'utf8');
    }

    return Buffer.from(text.endsWith('\n') ? text : `${text}\n`, 'utf8');
  }

  async #loadPersistedOffset() {
    try {
      const raw = await fs.readFile(this.#offsetFile, 'utf8');
      const parsed = JSON.parse(raw);
      if (Number.isInteger(parsed?.offset) && parsed.offset >= 0) {
        return parsed.offset;
      }
      return null;
    } catch {
      return null;
    }
  }

  async #persistOffset() {
    const tmpFile = `${this.#offsetFile}.tmp`;
    const body = JSON.stringify(
      {
        offset: this.#committedOffset,
        updatedAt: new Date().toISOString(),
      },
      null,
      2
    );
    await fs.writeFile(tmpFile, body, 'utf8');
    await fs.rename(tmpFile, this.#offsetFile);
  }
}
