#!/usr/bin/env python3
"""Docker healthcheck — probe Dagster GraphQL workspaceOrError.

Exit 0 if every location's loadStatus == "LOADED" (= code_server alive),
exit 1 otherwise.

Why this script exists
----------------------
The Dagster `code_server` child PID 11 can OOM-die while the parent
daemon/webserver process (PID 1) stays alive. `docker ps` keeps showing
"Up", `restart: unless-stopped` never fires, `dagster-daemon liveness-
check` still returns 0 (daemon writes heartbeat independent of child),
and `/server_info` returns static version JSON — all green from outside.

The only HTTP endpoint that reflects the code_server's actual state is
GraphQL `workspaceOrError.locationEntries[].loadStatus`:
  * "LOADED"      → code_server alive, definitions importable
  * "LOADING"     → boot in progress (start_period in compose covers this)
  * "NOT_LOADED"  → code_server dead / unreachable → unhealthy

Audit 2026-05-25 note: earlier versions of the healthcheck used `curl`
in the CMD-SHELL string, but the dagster image (debian:trixie-slim) has
neither curl nor wget. The check failed "command not found", autoheal
restarted the container, and the loop never settled. Python3 stdlib
(`urllib.request`) is always available and never needs a pip install.

Usage
-----
    healthcheck_dagster_gql.py [BASE_URL]

BASE_URL defaults to http://localhost:3000 (good for webserver healthcheck);
the daemon healthcheck passes http://dagster-webserver:3000 because
the daemon doesn't expose a GraphQL port of its own.
"""
import json
import sys
import urllib.error
import urllib.request

_QUERY = (
    '{"query":"{workspaceOrError{__typename'
    ' ... on Workspace{locationEntries{loadStatus}}}}"}'
)
_TIMEOUT_SEC = 5
_DEFAULT_BASE = "http://localhost:3000"


def main(argv: list[str]) -> int:
    base = (argv[1] if len(argv) > 1 else _DEFAULT_BASE).rstrip("/")
    url = f"{base}/graphql"
    req = urllib.request.Request(
        url,
        data=_QUERY.encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=_TIMEOUT_SEC) as resp:
            if resp.status != 200:
                print(f"unhealthy: HTTP {resp.status}", file=sys.stderr)
                return 1
            payload = json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
        print(f"unhealthy: connect failed: {exc}", file=sys.stderr)
        return 1
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        print(f"unhealthy: bad response: {exc}", file=sys.stderr)
        return 1

    workspace = (payload.get("data") or {}).get("workspaceOrError") or {}
    if workspace.get("__typename") != "Workspace":
        # PythonError, etc. — code_server is broken.
        print(f"unhealthy: workspaceOrError={workspace.get('__typename')}", file=sys.stderr)
        return 1

    entries = workspace.get("locationEntries") or []
    if not entries:
        print("unhealthy: no location entries", file=sys.stderr)
        return 1

    bad = [e for e in entries if e.get("loadStatus") != "LOADED"]
    if bad:
        statuses = [e.get("loadStatus") for e in bad]
        print(f"unhealthy: loadStatus={statuses}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
