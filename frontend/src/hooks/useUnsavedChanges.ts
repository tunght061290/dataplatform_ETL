import { useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { useBlocker } from 'react-router-dom';

/**
 * Block in-app navigation + browser unload when `dirty` is true.
 *
 * Usage:
 *   const blocker = useUnsavedChanges(form.formState.isDirty);
 *   {blocker.state === 'blocked' && (
 *     <ConfirmDialog open onOpenChange={...} onConfirm={blocker.proceed} ... />
 *   )}
 */
export function useUnsavedChanges(
  dirty: boolean,
  /** Query params whose change also unmounts the form (e.g. Settings' `tab`):
   *  switching `?tab=` used to bypass the guard and drop the edits. */
  opts: { watchParams?: string[] } = {},
) {
  const { t } = useTranslation();
  const watch = opts.watchParams ?? [];

  // Block in-app SPA navigation (react-router v6.4+)
  const blocker = useBlocker(({ currentLocation, nextLocation }) => {
    if (!dirty) return false;
    if (currentLocation.pathname !== nextLocation.pathname) return true;
    if (watch.length === 0) return false;
    const cur = new URLSearchParams(currentLocation.search);
    const next = new URLSearchParams(nextLocation.search);
    return watch.some((key) => cur.get(key) !== next.get(key));
  });

  // Block hard browser unload (tab close, reload, external link)
  useEffect(() => {
    if (!dirty) return;
    const handler = (e: BeforeUnloadEvent) => {
      e.preventDefault();
      // Modern browsers ignore custom strings but require returnValue set
      e.returnValue = t('common.unsavedChanges', 'You have unsaved changes');
      return e.returnValue;
    };
    window.addEventListener('beforeunload', handler);
    return () => window.removeEventListener('beforeunload', handler);
  }, [dirty, t]);

  return blocker;
}
