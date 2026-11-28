/** Contract between the Overview shell and the two surfaces it hosts.
 *
 * The shell owns the controls that are identical on both tabs — auto-refresh,
 * manual refresh, and the "observed at" caption — so they keep one position
 * and one meaning as the reader switches tabs. The surface owns its own
 * queries and reports back just enough for the shell to render those controls
 * honestly. */
export interface SurfaceStatus {
  /** A request is in flight; the shell spins its refresh icon. */
  busy: boolean;
  /** The newest observation is too old (or failed) to present as current. */
  stale: boolean;
  observedAt?: string | null;
}

export interface SurfaceProps {
  live: boolean;
  /** Incremented by the shell's refresh button. */
  refreshNonce: number;
  onStatus: (status: SurfaceStatus) => void;
}
