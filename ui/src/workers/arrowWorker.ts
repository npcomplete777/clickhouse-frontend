import { RecordBatchReader, tableFromIPC } from 'apache-arrow';
import type { PreflightReport } from '../types/api';

export interface WorkerExecuteRequest {
  type: 'execute';
  requestId: string;
  endpoint?: string;
  headers: Record<string, string>;
  body: string;
}

export interface WorkerAbortRequest {
  type: 'abort';
  requestId: string;
}

export type ArrowWorkerInbound = WorkerExecuteRequest | WorkerAbortRequest;

export interface WorkerProgressMessage {
  type: 'progress';
  requestId: string;
  wireBytes: number;
  chunks: number;
  preflight?: PreflightReport | null;
}

export interface WorkerResultMessage {
  type: 'result';
  requestId: string;
  ipcBuffer: ArrayBuffer;
  wireBytes: number;
  chunks: number;
  decodeMs: number;
  totalElapsedMs: number;
  rowCount: number;
  rowsPerSec: number;
  preflight?: PreflightReport | null;
}

export interface WorkerErrorMessage {
  type: 'error';
  requestId: string;
  error: string;
  aborted?: boolean;
}

export type ArrowWorkerOutbound =
  | WorkerProgressMessage
  | WorkerResultMessage
  | WorkerErrorMessage;

interface DedicatedWorkerScope {
  onmessage: ((ev: MessageEvent<ArrowWorkerInbound>) => void) | null;
  postMessage: (message: ArrowWorkerOutbound, transfer?: Transferable[]) => void;
}

const workerScope = self as unknown as DedicatedWorkerScope;
const activeControllers = new Map<string, AbortController>();

function parsePreflightHeader(headers: Headers): PreflightReport | null {
  const raw = headers.get('X-Granule-Preflight-Json');
  if (!raw) return null;
  try {
    return JSON.parse(raw) as PreflightReport;
  } catch {
    return null;
  }
}

async function handleExecute(msg: WorkerExecuteRequest): Promise<void> {
  const ac = new AbortController();
  activeControllers.set(msg.requestId, ac);
  const t0 = performance.now();

  try {
    const primaryEndpoint = msg.endpoint || '/api/v1/query/arrow';
    let res = await fetch(primaryEndpoint, {
      method: 'POST',
      headers: msg.headers,
      body: msg.body,
      signal: ac.signal,
    });

    if (res.status === 404 && primaryEndpoint !== '/api/v1/query/execute') {
      res = await fetch('/api/v1/query/execute', {
        method: 'POST',
        headers: msg.headers,
        body: msg.body,
        signal: ac.signal,
      });
    }

    if (!res.ok) {
      const errPayload = await res.json().catch(() => ({}));
      workerScope.postMessage({
        type: 'error',
        requestId: msg.requestId,
        error: errPayload.error || `Query execution failed (HTTP ${res.status})`,
      });
      return;
    }

    const preflight = parsePreflightHeader(res.headers);
    const chunkList: Uint8Array[] = [];
    let wireBytes = 0;
    let chunks = 0;

    if (res.body && typeof res.body.getReader === 'function') {
      const reader = res.body.getReader();
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        if (value && value.byteLength > 0) {
          chunkList.push(value);
          wireBytes += value.byteLength;
          chunks += 1;
          workerScope.postMessage({
            type: 'progress',
            requestId: msg.requestId,
            wireBytes,
            chunks,
            preflight: chunks === 1 ? preflight : undefined,
          });
        }
      }
    } else {
      const arr = new Uint8Array(await res.arrayBuffer());
      chunkList.push(arr);
      wireBytes = arr.byteLength;
      chunks = arr.byteLength > 0 ? 1 : 0;
    }

    const combined = new Uint8Array(wireBytes);
    let offset = 0;
    for (const part of chunkList) {
      combined.set(part, offset);
      offset += part.byteLength;
    }

    // Off-main-thread Apache Arrow IPC stream decode & batch verification
    const tDecode0 = performance.now();
    let rowCount = 0;
    if (wireBytes > 0) {
      const reader = RecordBatchReader.from(combined);
      let counted = 0;
      for (const batch of reader) {
        counted += batch.numRows;
      }
      if (counted > 0) {
        rowCount = counted;
      } else {
        const tbl = tableFromIPC(combined);
        rowCount = tbl.numRows;
      }
    }
    const rawDecodeMs = performance.now() - tDecode0;
    const decodeMs = Math.max(0.1, Math.round(rawDecodeMs * 10) / 10);
    const totalElapsedMs = Math.max(1, Math.round(performance.now() - t0));
    const rowsPerSec =
      rawDecodeMs > 0 ? Math.round(rowCount / (rawDecodeMs / 1000)) : rowCount;

    const ipcBuffer = combined.buffer;
    workerScope.postMessage(
      {
        type: 'result',
        requestId: msg.requestId,
        ipcBuffer,
        wireBytes,
        chunks,
        decodeMs,
        totalElapsedMs,
        rowCount,
        rowsPerSec,
        preflight,
      },
      [ipcBuffer],
    );
  } catch (err: unknown) {
    const isAbort =
      ac.signal.aborted || (err instanceof Error && err.name === 'AbortError');
    workerScope.postMessage({
      type: 'error',
      requestId: msg.requestId,
      error: isAbort ? 'Aborted' : err instanceof Error ? err.message : String(err),
      aborted: isAbort,
    });
  } finally {
    activeControllers.delete(msg.requestId);
  }
}

workerScope.onmessage = (ev: MessageEvent<ArrowWorkerInbound>) => {
  const msg = ev.data;
  if (!msg) return;
  if (msg.type === 'execute') {
    void handleExecute(msg);
  } else if (msg.type === 'abort') {
    const ac = activeControllers.get(msg.requestId);
    if (ac) {
      ac.abort();
      activeControllers.delete(msg.requestId);
    }
  }
};
