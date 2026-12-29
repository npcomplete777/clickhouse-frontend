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
 * so 10,000–100,000+ rows render via window virtualization without materializing
 * massive JS object arrays or triggering React GC pauses.
 */
export class ArrowColumnStore {
  readonly table: Table;
  readonly numRows: number;
  readonly columns: ArrowColumnInfo[];
  private readonly vectors: (Vector | null)[];

  constructor(table: Table) {
    this.table = table;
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
    return new ArrowColumnStore(tbl);
  }

  getValue(rowIndex: number, colIndex: number): unknown {
    const vec = this.vectors[colIndex];
    if (!vec) return null;
    return vec.get(rowIndex);
  }

  getByName(rowIndex: number, colName: string): unknown {
    const idx = this.columns.findIndex((c) => c.name === colName);
    if (idx === -1) return undefined;
    return this.getValue(rowIndex, idx);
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
        const d = new Date(ms);
        return d.toISOString().replace('T', ' ').replace('Z', '');
      }
    }
    if (col.isNumeric && typeof raw === 'number') {
      if (Number.isInteger(raw)) return raw.toLocaleString();
      return raw.toLocaleString(undefined, { maximumFractionDigits: 2 });
    }
    return String(raw);
  }

  computeFacets(candidateFields: { field: string; badge: string }[], maxSample = 5000): ColumnFacetSummary[] {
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

/**
 * Bi-Directional Piped AST string helpers so clicking visual pills, facets,
 * or JSON subpath filters inserts clean `| where ...` stages right after the source table.
 */
export function appendPipedFilter(query: string, field: string, op: string, rawVal: string | number): string {
  const formattedVal =
    typeof rawVal === 'number' || (typeof rawVal === 'string' && /^-?\d+(\.\d+)?$/.test(rawVal) && op !== '==' && op !== '!=')
      ? String(rawVal)
      : JSON.stringify(String(rawVal));

  const clause = `| where ${field} ${op} ${formattedVal}`;
  const lines = query
    .split('\n')
    .map((l) => l.trim())
    .filter(Boolean);

  if (lines.length === 0) {
    return clause;
  }

  // Insert right after source table or existing `| where` lines so filter stages stay grouped cleanly
  let insertIdx = 1;
  if (lines[0].startsWith('|')) {
    insertIdx = 0;
  }
  while (insertIdx < lines.length && lines[insertIdx].toLowerCase().startsWith('| where ')) {
    insertIdx++;
  }
  lines.splice(insertIdx, 0, clause);
  return lines.join('\n');
}

export function removePipedChip(query: string, field: string, op: string, value: string): string {
  const lines = query.split('\n');
  const needleQuoted = `${field} ${op} ${JSON.stringify(value)}`;
  const needleNum = `${field} ${op} ${value}`;

  const updated: string[] = [];
  for (const line of lines) {
    const trimmed = line.trim();
    if (trimmed.toLowerCase().startsWith('| where ')) {
      let expr = trimmed.slice('| where '.length).trim();
      if (expr === needleQuoted || expr === needleNum) {
        continue; // Drop whole single-clause where line
      }
      // Remove from compound `and` clause
      const parts = expr.split(/\s+and\s+/i).filter((p) => {
        const pt = p.trim();
        return pt !== needleQuoted && pt !== needleNum;
      });
      if (parts.length === 0) continue;
      updated.push(`| where ${parts.join(' and ')}`);
    } else {
      updated.push(line);
    }
  }
  return updated.join('\n');
}

export function formatBytes(bytes: number): string {
  if (!bytes || bytes <= 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  const i = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  const val = bytes / Math.pow(1024, i);
  return `${val >= 100 || i === 0 ? Math.round(val) : val.toFixed(1)} ${units[i]}`;
}
