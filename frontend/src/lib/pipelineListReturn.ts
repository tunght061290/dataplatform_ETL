/**
 * Bring the operator back to where they were in the pipeline list.
 *
 * The list scrolls inside `<main>`, not the window, so neither the browser
 * nor React Router's ScrollRestoration puts it back. Instead the list
 * remembers which pipeline was opened and from which URL (filters, search,
 * page live in the query string); on return it scrolls that row into view.
 * Session-scoped and short-lived: NN/g — saved position helps within a
 * session, and a list visited much later should open at the top.
 */

const KEY = 'pipelines_list_return';
const TTL_MS = 30 * 60 * 1000;

interface ReturnPoint {
  id: string;
  url: string;
  at: number;
}

function read(): ReturnPoint | null {
  try {
    const raw = sessionStorage.getItem(KEY);
    const point = raw ? (JSON.parse(raw) as ReturnPoint) : null;
    return point && Date.now() - point.at < TTL_MS ? point : null;
  } catch {
    return null;
  }
}

export function rememberListPosition(pipelineId: string, listUrl: string): void {
  try {
    sessionStorage.setItem(KEY, JSON.stringify({ id: pipelineId, url: listUrl, at: Date.now() }));
  } catch {
    /* blocked storage: the list simply opens at the top */
  }
}

/** Where the detail page's back button goes: the list as it was left. */
export function listReturnUrl(): string {
  return read()?.url ?? '/pipelines';
}

/** The pipeline to scroll to, once — later visits open the list normally. */
export function takeLastOpened(): string | null {
  const point = read();
  if (!point) return null;
  try {
    sessionStorage.setItem(KEY, JSON.stringify({ ...point, id: '' }));
  } catch {
    /* ignore */
  }
  return point.id || null;
}
