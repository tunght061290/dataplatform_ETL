import { useCallback, useMemo, useRef, useState } from 'react';

/** Multi-select over a pipeline's tables, by stable table id.
 *
 *  - Shift+click selects the range between the last clicked row and this one,
 *    in the order the rows are shown (the same rule as Gmail and GitHub), and
 *    gives the whole range the clicked row's new state.
 *  - A selection survives search and filter changes: an operator filters to
 *    "Lỗi", picks three, clears the filter and picks two more. Rows hidden by
 *    the current filter stay selected and are counted separately.
 *  - A table removed from the pipeline since it was picked drops out on its
 *    own, so a stale id can never reach the trigger call. */
export function useTableSelection(allIds: readonly string[]) {
  const [picked, setPicked] = useState<ReadonlySet<string>>(() => new Set());
  const anchor = useRef<string | null>(null);

  const selected = useMemo<ReadonlySet<string>>(() => {
    const live = new Set(allIds);
    const kept = [...picked].filter((id) => live.has(id));
    return kept.length === picked.size ? picked : new Set(kept);
  }, [picked, allIds]);

  /** `order` is the list as shown right now (after search and filter). */
  const toggle = useCallback(
    (id: string, order: readonly string[], range: boolean) => {
      // Read the anchor before queuing the update: the updater runs during the
      // next render, after the anchor below has already moved to `id`.
      const from = range && anchor.current ? order.indexOf(anchor.current) : -1;
      const to = order.indexOf(id);
      anchor.current = id;
      setPicked((prev) => {
        const next = new Set(prev);
        const on = !prev.has(id);
        const ids =
          from >= 0 && to >= 0
            ? order.slice(Math.min(from, to), Math.max(from, to) + 1)
            : [id];
        for (const x of ids) {
          if (on) next.add(x);
          else next.delete(x);
        }
        return next;
      });
    },
    [],
  );

  const setMany = useCallback((ids: readonly string[], on: boolean) => {
    anchor.current = null;
    setPicked((prev) => {
      const next = new Set(prev);
      for (const x of ids) {
        if (on) next.add(x);
        else next.delete(x);
      }
      return next;
    });
  }, []);

  const clear = useCallback(() => {
    anchor.current = null;
    setPicked(new Set());
  }, []);

  return { selected, toggle, setMany, clear };
}

export type TableSelection = ReturnType<typeof useTableSelection>;
