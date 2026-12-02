#!/bin/bash
# Step 1.12c2b2: makes sure one PostgreSQL login role exists, has its rights and can log in with the password in
# its file. Prints "applied" for each change and nothing else. Run as root.
#
#   ensure-login-role.sh ROLE SECRET_FILE ATTRIBUTES DATABASE [GROUP]
#
# The password goes to psql on its input: never on a command line, never into the output. It is set again only if
# the role cannot log in with it.
set -euo pipefail
role=$1 file=$2 attributes=$3 database=$4 group=${5:-}
cd /tmp
sql() { runuser -u postgres -- psql -X -q -v ON_ERROR_STOP=1 -At -d "$database" "$@"; }
login() { PGPASSWORD="$(cat "$file")" psql -X -w -h 127.0.0.1 -U "$role" -d "$database" -Atc 'SELECT 1' >/dev/null 2>&1; }

if [ -z "$(sql -c "SELECT 1 FROM pg_roles WHERE rolname = '$role'")" ]; then
    sql -c "CREATE ROLE $role LOGIN $attributes"
    echo applied
fi
if [ -n "$group" ] && [ -z "$(sql -c "SELECT 1 WHERE pg_has_role('$role', '$group', 'member')")" ]; then
    sql -c "GRANT $group TO $role"
    echo applied
fi
if ! login; then
    password=$(cat "$file")
    quote="'"
    printf "ALTER ROLE %s PASSWORD '%s';\n" "$role" "${password//$quote/$quote$quote}" | sql
    login || { echo "role $role still cannot log in" >&2; exit 1; }
    echo applied
fi
