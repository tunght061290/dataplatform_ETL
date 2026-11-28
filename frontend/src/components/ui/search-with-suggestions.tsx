import { useEffect, useRef, useState, type ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import { Clock, Search, X } from 'lucide-react';
import { Input } from '@/components/ui/input';
import {
  Popover,
  PopoverAnchor,
  PopoverContent,
} from '@/components/ui/popover';
import { cn } from '@/lib/utils';

const MAX_RECENTS = 5;
const SAVE_DEBOUNCE_MS = 1500;

function loadRecents(storageKey: string | undefined): string[] {
  if (!storageKey) return [];
  try {
    const raw = localStorage.getItem(storageKey);
    if (!raw) return [];
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed)
      ? (parsed as unknown[])
          .filter((s): s is string => typeof s === 'string')
          .slice(0, MAX_RECENTS)
      : [];
  } catch {
    return [];
  }
}

function saveRecent(storageKey: string | undefined, query: string) {
  if (!storageKey) return;
  const trimmed = query.trim();
  if (!trimmed) return;
  try {
    const list = loadRecents(storageKey);
    const next = [trimmed, ...list.filter((s) => s !== trimmed)].slice(
      0,
      MAX_RECENTS,
    );
    localStorage.setItem(storageKey, JSON.stringify(next));
  } catch {
    /* quota / disabled — silent */
  }
}

export interface SearchWithSuggestionsProps {
  value: string;
  onValueChange: (next: string) => void;
  placeholder?: string;
  /** localStorage key for recents. If omitted, recents are disabled. */
  storageKey?: string;
  className?: string;
  inputClassName?: string;
  /** Slot rendered under recents (e.g., popular tags). */
  extras?: ReactNode;
  /** Hint shown when popover is empty (no recents, no extras). */
  emptyHint?: string;
}

/**
 * Search input with a popover that opens on focus/click to show recent
 * searches (persisted in localStorage). Replacement for plain `<Input>` in
 * list-page filters so users get a visual cue when clicking the search box.
 *
 * Recents are auto-saved 1.5s after the user stops typing (non-empty value).
 * The Input itself stays the focused element — the popover never steals
 * focus, so typing continues to work while suggestions are visible.
 */
export function SearchWithSuggestions({
  value,
  onValueChange,
  placeholder,
  storageKey,
  className,
  inputClassName,
  extras,
  emptyHint,
}: SearchWithSuggestionsProps) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  const [recents, setRecents] = useState<string[]>(() =>
    loadRecents(storageKey),
  );
  const inputRef = useRef<HTMLInputElement>(null);

  // Refresh recents when popover opens (other tabs may have updated).
  useEffect(() => {
    if (open) setRecents(loadRecents(storageKey));
  }, [open, storageKey]);

  // Debounced auto-save of the current query into recents.
  useEffect(() => {
    if (!storageKey) return;
    const trimmed = value.trim();
    if (!trimmed) return;
    const timer = setTimeout(() => {
      saveRecent(storageKey, trimmed);
    }, SAVE_DEBOUNCE_MS);
    return () => clearTimeout(timer);
  }, [value, storageKey]);

  const clearAllRecents = () => {
    if (!storageKey) return;
    try {
      localStorage.removeItem(storageKey);
    } catch {
      /* ignore */
    }
    setRecents([]);
  };

  const pickRecent = (r: string) => {
    onValueChange(r);
    setOpen(false);
    inputRef.current?.blur();
  };

  const hasContent = recents.length > 0 || !!extras;

  return (
    // Never open an empty popover: it covered the table under the search box.
    <Popover open={open && hasContent} onOpenChange={setOpen}>
      {/* Use PopoverAnchor (asChild) instead of PopoverTrigger asChild around
          the Input. PopoverTrigger injects click/keydown handlers via Slot
          which can swallow keystrokes on controlled inputs in Radix 1.1.x —
          the popover open/close is already managed manually below. */}
      <PopoverAnchor asChild>
        {/* `data-page-search` is the focus target for the global `/` shortcut
            (wired in Header.tsx — 2026-05-18 Search Audit). The shortcut
            picks the first such element on the page, so only mount one
            SearchWithSuggestions per page (which is the case today). */}
        <div className={cn('relative', className)} data-page-search>
          <Search className="pointer-events-none absolute left-3 top-1/2 z-10 w-4 h-4 -translate-y-1/2 text-muted-foreground" />
          <Input
            ref={inputRef}
            value={value}
            onChange={(e) => onValueChange(e.target.value)}
            placeholder={placeholder}
            className={cn('pl-10', value && 'pr-9', inputClassName)}
            onFocus={() => setOpen(true)}
            onClick={() => setOpen(true)}
            onKeyDown={(e) => {
              if (e.key === 'Enter') {
                saveRecent(storageKey, value);
                setRecents(loadRecents(storageKey));
                setOpen(false);
                inputRef.current?.blur();
              } else if (e.key === 'Escape') {
                setOpen(false);
              }
            }}
          />
          {value && (
            <button
              type="button"
              onClick={() => {
                onValueChange('');
                inputRef.current?.focus();
              }}
              aria-label={t('common.clearSearch', 'Xóa nội dung tìm kiếm')}
              className="absolute right-2 top-1/2 z-10 -translate-y-1/2 rounded-sm p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
            >
              <X className="h-3.5 w-3.5" />
            </button>
          )}
        </div>
      </PopoverAnchor>
      <PopoverContent
        align="start"
        sideOffset={4}
        className="w-[var(--radix-popover-trigger-width)] p-0"
        // Keep focus in the Input so typing still works while popover open.
        onOpenAutoFocus={(e) => e.preventDefault()}
      >
        <div className="p-2 space-y-1">
          {recents.length > 0 && (
            <div>
              <div className="flex items-center justify-between px-2 py-1">
                <span className="flex items-center gap-1 text-xs text-muted-foreground">
                  <Clock className="w-3 h-3" /> {t('common.recentSearches', 'Tìm kiếm gần đây')}
                </span>
                <button
                  type="button"
                  onMouseDown={(e) => e.preventDefault()}
                  onClick={clearAllRecents}
                  className="text-[11px] text-muted-foreground hover:text-foreground"
                >
                  {t('common.clearAll', 'Xóa tất cả')}
                </button>
              </div>
              {recents.map((r) => (
                <button
                  key={r}
                  type="button"
                  onMouseDown={(e) => e.preventDefault()}
                  onClick={() => pickRecent(r)}
                  className="flex w-full items-center gap-2 rounded-sm px-2 py-1.5 text-left text-sm hover:bg-accent"
                >
                  <Search className="w-3.5 h-3.5 shrink-0 text-muted-foreground" />
                  <span className="truncate">{r}</span>
                </button>
              ))}
            </div>
          )}
          {extras}
          {!hasContent && (
            <div className="px-2 py-3 text-center text-xs text-muted-foreground">
              {emptyHint ?? t('common.startTypingToSearch', 'Bắt đầu gõ để tìm kiếm')}
            </div>
          )}
        </div>
      </PopoverContent>
    </Popover>
  );
}
