import { tableFromIPC, Table, Vector } from 'apache-arrow';

export interface ArrowColumnInfo {
  name: string;
  chType: string;
  arrowType: string;
  isJSON: boolean;
  isTimestamp: boolean;
  isNumeric: boolean;
}

export interface FacetBucket {
  value: string;
  count: number;
  pct: number;
}

export interface ColumnFacetSummary {
  field: string;
  badge: string;
  buckets: FacetBucket[];
}

/**
 * ArrowColumnStore wraps an Apache Arrow IPC Table in columnar typed vectors
 * and retains the raw IPC buffer for zero-round-trip .arrow / CSV / NDJSON export.
 */
export class ArrowColumnStore {
  readonly table: Table;
  readonly rawIPC: ArrayBuffer;
  readonly numRows: number;
  readonly columns: ArrowColumnInfo[];
  private readonly vectors: (Vector | null)[];

  constructor(table: Table, rawIPC: ArrayBuffer) {
    this.table = table;
    this.rawIPC = rawIPC;
    this.numRows = table.numRows;
    this.columns = table.schema.fields.map((f) => {
      const chType = f.metadata.get('ch_type') || String(f.type);
      const arrowType = String(f.type);
      const isJSON =
        chType === 'JSON' ||
        chType.startsWith('JSON(') ||
        chType.startsWith('Map(') ||
        chType.startsWith('Array(');
      const isTimestamp = chType.includes('DateTime') || arrowType.includes('Timestamp');
      const isNumeric =
        !isTimestamp &&
        (chType.startsWith('Int') ||
          chType.startsWith('UInt') ||
          chType.startsWith('Float') ||
          chType.startsWith('Decimal'));
      return {
        name: f.name,
        chType,
        arrowType,
        isJSON,
        isTimestamp,
        isNumeric,
      };
    });
    this.vectors = this.columns.map((_, idx) => table.getChildAt(idx));
  }

  static fromIPCBuffer(buf: ArrayBuffer): ArrowColumnStore {
    const tbl = tableFromIPC(new Uint8Array(buf));
    return new ArrowColumnStore(tbl, buf);
  }

  getValue(rowIndex: number, colIndex: number): unknown {
    const vec = this.vectors[colIndex];
    if (!vec) return null;
    return vec.get(rowIndex);
  }

  getRowObject(rowIndex: number): Record<string, unknown> {
    const obj: Record<string, unknown> = {};
    for (let c = 0; c < this.columns.length; c++) {
      const col = this.columns[c];
      const raw = this.getValue(rowIndex, c);
      if (col.isTimestamp && typeof raw === 'number') {
        obj[col.name] = new Date(raw).toISOString();
      } else if (col.isJSON && typeof raw === 'string') {
        try {
          obj[col.name] = JSON.parse(raw);
        } catch {
          obj[col.name] = raw;
        }
      } else {
        obj[col.name] = raw;
      }
    }
    return obj;
  }

  formatCell(rowIndex: number, colIndex: number): string {
    const raw = this.getValue(rowIndex, colIndex);
    if (raw === null || raw === undefined) return '—';
    const col = this.columns[colIndex];
    if (col.isTimestamp) {
      const ms = typeof raw === 'number' ? raw : Number(raw);
      if (!Number.isNaN(ms) && ms > 0) {
        return new Date(ms).toISOString().replace('T', ' ').replace('Z', '');
      }
    }
    if (col.isNumeric && typeof raw === 'number') {
      if (Number.isInteger(raw)) return raw.toLocaleString();
      return raw.toLocaleString(undefined, { maximumFractionDigits: 2 });
    }
    return String(raw);
  }

  toCSV(): string {
    const escapeCSV = (val: string): string => {
      if (val.includes('"') || val.includes(',') || val.includes('\n') || val.includes('\r')) {
        return `"${val.replace(/"/g, '""')}"`;
      }
      return val;
    };
    const lines: string[] = [this.columns.map((c) => escapeCSV(c.name)).join(',')];
    for (let r = 0; r < this.numRows; r++) {
      const rowCells: string[] = [];
      for (let c = 0; c < this.columns.length; c++) {
        const raw = this.getValue(r, c);
        if (raw === null || raw === undefined) {
          rowCells.push('');
        } else if (this.columns[c].isTimestamp && typeof raw === 'number') {
          rowCells.push(escapeCSV(new Date(raw).toISOString()));
        } else {
          rowCells.push(escapeCSV(String(raw)));
        }
      }
      lines.push(rowCells.join(','));
    }
    return lines.join('\n');
  }

  toNDJSON(): string {
    const lines: string[] = [];
    for (let r = 0; r < this.numRows; r++) {
      lines.push(JSON.stringify(this.getRowObject(r)));
    }
    return lines.join('\n');
  }

  computeFacets(
    candidateFields: { field: string; badge: string }[],
    maxSample = 5000,
  ): ColumnFacetSummary[] {
    if (this.numRows === 0) return [];
    const sampleCount = Math.min(this.numRows, maxSample);
    const results: ColumnFacetSummary[] = [];

    for (const cand of candidateFields) {
      const colIdx = this.columns.findIndex((c) => c.name === cand.field);
      if (colIdx === -1) continue;
      const col = this.columns[colIdx];
      if (col.isTimestamp || col.isJSON || col.isNumeric) continue;

      const counts = new Map<string, number>();
      for (let r = 0; r < sampleCount; r++) {
        const v = this.getValue(r, colIdx);
        if (v === null || v === undefined || v === '') continue;
        const s = String(v);
        counts.set(s, (counts.get(s) || 0) + 1);
      }
      if (counts.size === 0 || counts.size > 200) continue;

      const sorted = Array.from(counts.entries())
        .sort((a, b) => b[1] - a[1])
        .slice(0, 6)
        .map(([value, count]) => ({
          value,
          count,
          pct: Math.round((count / sampleCount) * 1000) / 10,
        }));

      results.push({
        field: cand.field,
        badge: cand.badge,
        buckets: sorted,
      });
      if (results.length >= 6) break;
    }
    return results;
  }
}

export function triggerBrowserDownload(blobParts: BlobPart[], mimeType: string, filename: string) {
  const blob = new Blob(blobParts, { type: mimeType });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

export function appendPipedFilter(
  query: string,
  field: string,
  op: string,
  rawVal: string | number,
): string {
  if (op === 'is null' || op === 'is not null') {
    const clause = `| where ${field} ${op}`;
    const lines = query
      .split('\n')
      .map((l) => l.trim())
      .filter(Boolean);
    lines.splice(Math.min(1, lines.length), 0, clause);
    return lines.join('\n');
  }

  const formattedVal =
    typeof rawVal === 'number' ||
    (typeof rawVal === 'string' &&
      /^-?\d+(\.\d+)?$/.test(rawVal) &&
      op !== '==' &&
      op !== '!=')
      ? String(rawVal)
      : JSON.stringify(String(rawVal));

  const clause = `| where ${field} ${op} ${formattedVal}`;
  const lines = query
    .split('\n')
    .map((l) => l.trim())
    .filter(Boolean);

  if (lines.length === 0) return clause;

  let insertIdx = lines[0].startsWith('|') ? 0 : 1;
  while (insertIdx < lines.length && lines[insertIdx].toLowerCase().startsWith('| where ')) {
    insertIdx++;
  }
  lines.splice(insertIdx, 0, clause);
  return lines.join('\n');
}

export function formatBytes(bytes: number): string {
  if (!bytes || bytes <= 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  const i = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  const val = bytes / Math.pow(1024, i);
  return `${val >= 100 || i === 0 ? Math.round(val) : val.toFixed(1)} ${units[i]}`;
}
