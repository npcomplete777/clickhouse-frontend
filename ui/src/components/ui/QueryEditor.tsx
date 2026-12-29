import React, { useMemo } from 'react';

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
  'is',
  'null',
  'empty',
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
  'countif',
  'sum',
  'sumif',
  'avg',
  'avgif',
  'min',
  'max',
  'uniq',
  'uniqif',
  'count_distinct',
  'stddev',
  'stddevpop',
  'argmax',
  'argmin',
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

function highlightLine(line: string): React.ReactNode {
  if (line.length === 0) {
    // Preserve exact 21px line height on empty lines so <pre> matches <textarea> line-for-line
    return '\u200B';
  }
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
 * QueryEditor uses a single shared outer scroll container wrapping both the gutter
 * and an intrinsic-height `<pre>` + `overflow-hidden` `<textarea>` overlay.
 * Because neither `<pre>` nor `<textarea>` ever mounts its own scrollbar, their
 * content boxes share identical pixel width (zero wrap/caret drift) while staying
 * bounded to max-h-[168px] even on 30-line Raw SQL queries.
 */
export const QueryEditor: React.FC<QueryEditorProps> = ({
  value,
  onChange,
  onExecute,
  placeholder,
}) => {
  const lines = useMemo(() => value.split('\n'), [value]);
  const visualLineCount = Math.max(lines.length, 3);

  return (
    <div className="max-h-[168px] overflow-y-auto flex items-stretch bg-[#0b0b0e] font-mono text-[12.5px] leading-[21px]">
      {/* Line Number Gutter */}
      <div
        aria-hidden="true"
        className="select-none py-2.5 px-2.5 text-right bg-[#0e0e12] border-r border-[#1c1c22] text-[#52525e] text-[11px] leading-[21px] shrink-0"
      >
        {Array.from({ length: visualLineCount }, (_, i) => (
          <div key={i}>{String(i + 1).padStart(2, '0')}</div>
        ))}
      </div>

      {/* Zero-Drift Intrinsic Overlay */}
      <div className="relative flex-1 min-w-0">
        <pre
          aria-hidden="true"
          className="pointer-events-none m-0 py-2.5 px-3 min-h-[84px] whitespace-pre-wrap break-words font-mono text-[12.5px] leading-[21px]"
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
          spellCheck={false}
          autoCapitalize="off"
          autoComplete="off"
          autoCorrect="off"
          onChange={(e) => onChange(e.target.value)}
          onKeyDown={(e) => {
            if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
              e.preventDefault();
              onExecute();
            }
          }}
          className="code-font absolute inset-0 w-full h-full overflow-hidden m-0 py-2.5 px-3 bg-transparent text-transparent caret-[#e5a93c] resize-none focus:outline-none whitespace-pre-wrap break-words font-mono text-[12.5px] leading-[21px]"
        />
      </div>
    </div>
  );
};
