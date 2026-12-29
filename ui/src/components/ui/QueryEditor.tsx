import React, { useMemo, useRef } from 'react';

interface QueryEditorProps {
  value: string;
  onChange: (next: string) => void;
  onExecute: () => void;
  placeholder?: string;
}

const STAGE_WORDS = new Set([
  'where',
  'filter',
  'summarize',
  'stats',
  'by',
  'extend',
  'project',
  'select',
  'sort',
  'order',
  'limit',
  'top',
  'asc',
  'desc',
  'and',
  'or',
  'not',
  'in',
  'contains',
  'startswith',
  'from',
  'prewhere',
  'group',
  'having',
  'as',
  'interval',
  'left',
  'any',
  'join',
]);

const FUNC_WORDS = new Set([
  'count',
  'sum',
  'avg',
  'min',
  'max',
  'uniq',
  'p50',
  'p90',
  'p95',
  'p99',
  'quantile',
  'quantiletdigest',
  'bin',
  'now',
  'tojsonstring',
  'tostring',
  'tofloat64orzero',
  'todatetime64',
  'tostartofinterval',
  'coalesce',
]);

function highlightLine(line: string): React.ReactNode[] {
  const nodes: React.ReactNode[] = [];
  const tokenRegex =
    /("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|\||==|!=|>=|<=|=~|!~|[=><()]|\b\d+(?:\.\d+)?(?:ms|s|m|h|d|w)?\b|\b[A-Za-z_][A-Za-z0-9_.]*\b|\s+|.)/g;
  let match: RegExpExecArray | null;
  let idx = 0;

  while ((match = tokenRegex.exec(line)) !== null) {
    const tok = match[0];
    const lower = tok.toLowerCase();
    const key = idx++;

    if (tok === '|') {
      nodes.push(
        <span key={key} className="text-[#e5a93c] font-semibold">
          {tok}
        </span>,
      );
    } else if (tok.startsWith('"') || tok.startsWith("'")) {
      nodes.push(
        <span key={key} className="text-[#86efac]">
          {tok}
        </span>,
      );
    } else if (/^\d/.test(tok)) {
      nodes.push(
        <span key={key} className="text-[#fdba74]">
          {tok}
        </span>,
      );
    } else if (STAGE_WORDS.has(lower)) {
      nodes.push(
        <span key={key} className="text-[#93c5fd] font-medium">
          {tok}
        </span>,
      );
    } else if (FUNC_WORDS.has(lower)) {
      nodes.push(
        <span key={key} className="text-[#fcd34d]">
          {tok}
        </span>,
      );
    } else if (/^(==|!=|>=|<=|=~|!~|=|>|<)$/.test(tok)) {
      nodes.push(
        <span key={key} className="text-[#a1a1aa]">
          {tok}
        </span>,
      );
    } else {
      nodes.push(
        <span key={key} className="text-[#ededf0]">
          {tok}
        </span>,
      );
    }
  }
  return nodes;
}

/**
 * QueryEditor provides a crisp guttered, syntax-highlighted Piped QL & ClickHouse SQL
 * surface with zero external Monaco weight.
 */
export const QueryEditor: React.FC<QueryEditorProps> = ({
  value,
  onChange,
  onExecute,
  placeholder,
}) => {
  const preRef = useRef<HTMLPreElement | null>(null);
  const lines = useMemo(() => value.split('\n'), [value]);
  const rowCount = Math.max(3, Math.min(lines.length, 9));

  return (
    <div className="flex items-stretch bg-[#0b0b0e] font-mono text-[12.5px] leading-[21px]">
      {/* Line Number Gutter */}
      <div
        aria-hidden="true"
        className="select-none py-2.5 px-2.5 text-right bg-[#0e0e12] border-r border-[#1c1c22] text-[#52525e] text-[11px] leading-[21px] shrink-0"
      >
        {Array.from({ length: Math.max(lines.length, 3) }, (_, i) => (
          <div key={i}>{String(i + 1).padStart(2, '0')}</div>
        ))}
      </div>

      {/* Synchronized Highlight Layer + Transparent Native Caret Textarea */}
      <div className="relative flex-1 min-w-0 overflow-hidden">
        <pre
          ref={preRef}
          aria-hidden="true"
          className="pointer-events-none m-0 py-2.5 px-3 whitespace-pre-wrap break-words font-mono text-[12.5px] leading-[21px] overflow-hidden"
        >
          {value ? (
            lines.map((line, i) => (
              <div key={i} className="min-h-[21px]">
                {highlightLine(line)}
              </div>
            ))
          ) : (
            <span className="text-[#52525e]">{placeholder}</span>
          )}
        </pre>

        <textarea
          value={value}
          rows={rowCount}
          spellCheck={false}
          autoCapitalize="off"
          autoComplete="off"
          autoCorrect="off"
          onChange={(e) => onChange(e.target.value)}
          onScroll={(e) => {
            if (preRef.current) {
              preRef.current.scrollTop = e.currentTarget.scrollTop;
            }
          }}
          onKeyDown={(e) => {
            if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
              e.preventDefault();
              onExecute();
            }
          }}
          className="code-font absolute inset-0 w-full h-full m-0 py-2.5 px-3 bg-transparent text-transparent caret-[#e5a93c] resize-none focus:outline-none whitespace-pre-wrap break-words font-mono text-[12.5px] leading-[21px]"
        />
      </div>
    </div>
  );
};
