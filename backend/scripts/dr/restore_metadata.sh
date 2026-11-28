#!/usr/bin/env bash
# Restore one metadata dump (app/queue/tasks/metadata_backup.py) into an EMPTY
# database, stopping at the first real error.
#
#   PGHOST=… PGPORT=… PGUSER=… PGPASSWORD=… restore_metadata.sh <file.dump> <target_db>
#
# The dumps are written by pg_dump 17 (the app image) while the server is 16.
# pg_dump 17 emits `SET transaction_timeout`, which a 16 server rejects; plain
# pg_restore then exits 1 even though every row loaded, and an operator cannot
# tell that from a failed restore. The one statement is dropped here, and every
# other error stops the restore (ON_ERROR_STOP).
#
# Roles are cluster objects and are not in a database dump, but its GRANTs
# name them (dp_reader since 2026-09-18). On a rebuilt server the restore
# stopped at the first such GRANT — found by the 24/09 drill. Missing roles
# are created NOLOGIN first; set their passwords before handing them out.
set -euo pipefail
dump="${1:?dump file}"
target="${2:?target database (must be empty)}"
pg_restore --list "$dump" >/dev/null   # refuse a damaged file before touching anything

# Grantees, and the owners that ALTER DEFAULT PRIVILEGES ... FOR ROLE names.
acl=$(pg_restore --no-owner -f - "$dump" \
  | grep -E '^(GRANT|REVOKE|ALTER DEFAULT PRIVILEGES) ' || true)
roles=$( { printf '%s\n' "$acl" \
             | grep -oE ' (TO|FROM) [A-Za-z_][A-Za-z0-9_]*;$' \
             | sed -E 's/^ (TO|FROM) //; s/;$//'
           printf '%s\n' "$acl" \
             | grep -oE 'FOR ROLE [A-Za-z_][A-Za-z0-9_]*' \
             | sed -E 's/^FOR ROLE //'
         } | grep -vx 'PUBLIC' | sort -u || true)
for role in $roles; do
  created=$(psql -X -q -t -A -v ON_ERROR_STOP=1 -d "$target" -c "
    DO \$\$BEGIN
      IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '$role') THEN
        CREATE ROLE \"$role\" NOLOGIN;
        RAISE NOTICE 'created';
      END IF;
    END\$\$;" 2>&1 | grep -c created || true)
  if [ "$created" != "0" ]; then
    echo "role $role did not exist: created NOLOGIN — set a password before use" >&2
  fi
done

pg_restore --no-owner -f - "$dump" \
  | grep -v '^SET transaction_timeout' \
  | psql -X -q -v ON_ERROR_STOP=1 -d "$target"
echo "restored $dump into $target"
