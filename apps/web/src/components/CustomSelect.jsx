import React, { useEffect, useId, useRef, useState } from 'react';
import { Check, ChevronDown } from 'lucide-react';

/**
 * Accessible, softly rounded dropdown select replacing stiff native <select> menus.
 */
export default function CustomSelect({
  id,
  value,
  onChange,
  options = [],
  placeholder = 'Chọn...',
  ariaLabel,
  className = '',
  triggerClassName = '',
  menuClassName = '',
  align = 'left',
  disabled = false,
}) {
  const [open, setOpen] = useState(false);
  const [highlightedIndex, setHighlightedIndex] = useState(-1);
  const rootRef = useRef(null);
  const listRef = useRef(null);
  const generatedId = useId();
  const listboxId = `${id || generatedId}-listbox`;

  const selectedIndex = options.findIndex((opt) => opt.value === value);
  const selectedOption = selectedIndex >= 0 ? options[selectedIndex] : null;

  useEffect(() => {
    if (!open) return;

    const handlePointerDown = (e) => {
      if (rootRef.current && !rootRef.current.contains(e.target)) {
        setOpen(false);
      }
    };
    const handleKeyDown = (e) => {
      if (e.key === 'Escape') {
        setOpen(false);
      }
    };

    document.addEventListener('mousedown', handlePointerDown);
    document.addEventListener('keydown', handleKeyDown);
    return () => {
      document.removeEventListener('mousedown', handlePointerDown);
      document.removeEventListener('keydown', handleKeyDown);
    };
  }, [open]);

  useEffect(() => {
    if (open) {
      setHighlightedIndex(selectedIndex >= 0 ? selectedIndex : 0);
    }
  }, [open, selectedIndex]);

  useEffect(() => {
    if (!open || highlightedIndex < 0 || !listRef.current) return;
    const activeEl = listRef.current.children[highlightedIndex];
    if (activeEl && typeof activeEl.scrollIntoView === 'function') {
      activeEl.scrollIntoView({ block: 'nearest' });
    }
  }, [open, highlightedIndex]);

  const handleSelect = (optValue) => {
    setOpen(false);
    if (optValue !== value) {
      onChange(optValue);
    }
  };

  const handleTriggerKeyDown = (e) => {
    if (disabled) return;
    if (e.key === 'Enter' || e.key === ' ') {
      e.preventDefault();
      if (open && highlightedIndex >= 0 && options[highlightedIndex]) {
        handleSelect(options[highlightedIndex].value);
      } else {
        setOpen((prev) => !prev);
      }
    } else if (e.key === 'ArrowDown') {
      e.preventDefault();
      if (!open) {
        setOpen(true);
      } else if (options.length > 0) {
        setHighlightedIndex((prev) => (prev + 1) % options.length);
      }
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      if (!open) {
        setOpen(true);
      } else if (options.length > 0) {
        setHighlightedIndex((prev) => (prev - 1 + options.length) % options.length);
      }
    }
  };

  return (
    <div ref={rootRef} className={`relative ${className}`}>
      <button
        id={id}
        type="button"
        disabled={disabled}
        aria-haspopup="listbox"
        aria-expanded={open}
        aria-controls={listboxId}
        aria-label={ariaLabel}
        onClick={() => !disabled && setOpen((prev) => !prev)}
        onKeyDown={handleTriggerKeyDown}
        className={`w-full inline-flex items-center justify-between gap-2.5 px-3.5 h-9 text-xs font-medium rounded-lg border transition-all duration-150 cursor-pointer text-left ${
          open
            ? 'bg-white border-[#C2410C] ring-2 ring-[#C2410C]/15 text-[#18181B]'
            : 'bg-[#FAF8F5] border-[#D6CEC2] text-[#18181B] hover:border-[#B8AEA0] hover:bg-white'
        } ${disabled ? 'opacity-50 cursor-not-allowed' : ''} ${triggerClassName}`}
      >
        <span className="truncate">{selectedOption ? selectedOption.label : placeholder}</span>
        <ChevronDown
          className={`w-3.5 h-3.5 shrink-0 text-[#78716C] transition-transform duration-150 ${
            open ? 'rotate-180 text-[#C2410C]' : ''
          }`}
        />
      </button>

      {open && (
        <ul
          ref={listRef}
          id={listboxId}
          role="listbox"
          aria-label={ariaLabel}
          className={`absolute z-50 mt-1.5 min-w-full w-max max-w-[min(92vw,34rem)] max-h-72 overflow-y-auto p-1.5 rounded-xl bg-white border border-[#E5DFD6] shadow-[0_14px_34px_-10px_rgba(24,24,27,0.16)] dropdown-reveal ${
            align === 'right' ? 'right-0' : 'left-0'
          } ${menuClassName}`}
        >
          {options.length === 0 ? (
            <li className="px-3 py-2 text-xs text-[#78716C]">Không có lựa chọn</li>
          ) : (
            options.map((opt, idx) => {
              const isSelected = opt.value === value;
              const isHighlighted = idx === highlightedIndex;
              return (
                <li
                  key={opt.value}
                  role="option"
                  aria-selected={isSelected}
                  onMouseEnter={() => setHighlightedIndex(idx)}
                  onClick={() => handleSelect(opt.value)}
                  className={`flex items-center justify-between gap-3 px-3 py-2 rounded-lg text-xs cursor-pointer transition-colors duration-100 ${
                    isSelected
                      ? 'bg-[#FFF7ED] text-[#9A3412] font-semibold'
                      : isHighlighted
                        ? 'bg-[#F3EFEA] text-[#18181B] font-medium'
                        : 'text-[#3F3F46] font-medium hover:bg-[#F3EFEA]'
                  }`}
                >
                  <span className="truncate">{opt.label}</span>
                  {isSelected && <Check className="w-3.5 h-3.5 shrink-0 text-[#C2410C]" />}
                </li>
              );
            })
          )}
        </ul>
      )}
    </div>
  );
}
