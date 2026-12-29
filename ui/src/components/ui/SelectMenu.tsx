import React, { useEffect, useRef, useState } from 'react';
import { Check, ChevronDown } from 'lucide-react';

export interface SelectOption {
  value: string;
  label: string;
  meta?: string;
  description?: string;
}

interface SelectMenuProps {
  value: string;
  options: SelectOption[];
  onChange: (val: string) => void;
  placeholder?: string;
  prefix?: React.ReactNode;
  align?: 'left' | 'right';
  widthClass?: string;
  compact?: boolean;
}

export const SelectMenu: React.FC<SelectMenuProps> = ({
  value,
  options,
  onChange,
  placeholder = 'Select...',
  prefix,
  align = 'left',
  widthClass = 'w-64',
  compact = false,
}) => {
  const [open, setOpen] = useState(false);
  const rootRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (!open) return;
    const onDocClick = (e: MouseEvent) => {
      if (rootRef.current && !rootRef.current.contains(e.target as Node)) {
        setOpen(false);
      }
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setOpen(false);
    };
    document.addEventListener('mousedown', onDocClick);
    document.addEventListener('keydown', onKey);
    return () => {
      document.removeEventListener('mousedown', onDocClick);
      document.removeEventListener('keydown', onKey);
    };
  }, [open]);

  const active = options.find((o) => o.value === value);

  return (
    <div ref={rootRef} className="relative inline-block">
      <button
        type="button"
        onClick={() => setOpen((o) => !o)}
        className={`inline-flex items-center justify-between gap-2 rounded bg-[#151519] hover:bg-[#1b1b21] border border-[#25252d] hover:border-[#34343f] text-[#ededf0] transition cursor-pointer ${
          compact ? 'px-2 py-1 text-[11.5px]' : 'px-2.5 py-1.5 text-xs'
        }`}
      >
        <span className="inline-flex items-center gap-1.5 truncate">
          {prefix}
          <span className={active ? 'font-medium text-[#ededf0]' : 'text-[#7c7c8a]'}>
            {active ? active.label : placeholder}
          </span>
          {active?.meta && (
            <span className="text-[10.5px] font-mono text-[#6e6e7a] ml-0.5">{active.meta}</span>
          )}
        </span>
        <ChevronDown className="w-3.5 h-3.5 text-[#71717a] shrink-0" />
      </button>

      {open && (
        <div
          className={`absolute z-50 mt-1 ${widthClass} max-h-72 overflow-y-auto rounded-md bg-[#16161b] border border-[#2c2c35] shadow-2xl py-1 ${
            align === 'right' ? 'right-0' : 'left-0'
          }`}
        >
          {options.length === 0 ? (
            <div className="px-3 py-2 text-xs text-[#666672] font-mono">No items</div>
          ) : (
            options.map((opt) => {
              const isSelected = opt.value === value;
              return (
                <button
                  key={opt.value}
                  type="button"
                  onClick={() => {
                    onChange(opt.value);
                    setOpen(false);
                  }}
                  className={`w-full text-left px-2.5 py-1.5 flex items-start justify-between gap-2 transition cursor-pointer ${
                    isSelected ? 'bg-[#22222a] text-white' : 'text-[#c8c8d0] hover:bg-[#1d1d24]'
                  }`}
                >
                  <div className="min-w-0 flex-1">
                    <div className="flex items-center justify-between gap-2">
                      <span className="text-xs font-medium truncate">{opt.label}</span>
                      {opt.meta && (
                        <span className="text-[10px] font-mono text-[#71717a] shrink-0">{opt.meta}</span>
                      )}
                    </div>
                    {opt.description && (
                      <div className="text-[10.5px] text-[#787884] truncate mt-0.5">{opt.description}</div>
                    )}
                  </div>
                  <div className="w-3.5 pt-0.5 shrink-0">
                    {isSelected && <Check className="w-3.5 h-3.5 text-[#e5a93c]" />}
                  </div>
                </button>
              );
            })
          )}
        </div>
      )}
    </div>
  );
};
