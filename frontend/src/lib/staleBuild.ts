// A tab opened before a deploy still runs the old build. Every deploy empties
// dist/, so the first time that tab opens a screen it has not loaded yet, the
// lazy chunk it asks for is gone (404) and the route boundary showed a generic
// "Đã có lỗi xảy ra" — on every screen, until the user thought to press F5
// (24/09). The fix is the one Vite documents: reload once onto the new build.

const RELOAD_KEY = 'dp:stale-build-reload-at';
// A second failure inside this window means the reload did not help (the
// asset is really missing); stop reloading and let the boundary explain.
const RELOAD_GUARD_MS = 30_000;

const CHUNK_ERROR =
  /Failed to fetch dynamically imported module|Importing a module script failed|error loading dynamically imported module|Unable to preload CSS|Loading (CSS )?chunk \S+ failed|ChunkLoadError/i;

export function isStaleBuildError(error: unknown): boolean {
  if (!error) return false;
  const text =
    error instanceof Error
      ? `${error.name} ${error.message}`
      : typeof error === 'string'
        ? error
        : '';
  return CHUNK_ERROR.test(text);
}

/** Reload onto the current build unless that was just tried. */
export function reloadForNewBuild(): boolean {
  let last = 0;
  try {
    last = Number(sessionStorage.getItem(RELOAD_KEY) || 0);
  } catch {
    // Storage blocked: fall through and reload once per page life instead.
  }
  if (Date.now() - last < RELOAD_GUARD_MS) return false;
  try {
    sessionStorage.setItem(RELOAD_KEY, String(Date.now()));
  } catch {
    // ignore
  }
  window.location.reload();
  return true;
}

export function installStaleBuildRecovery(): void {
  window.addEventListener('vite:preloadError', (event) => {
    if (reloadForNewBuild()) event.preventDefault();
  });
}
