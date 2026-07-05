#!/usr/bin/env bash
# Manual / dev launcher: load config from an env file, then run scheduleur — the
# non-systemd equivalent of the unit's EnvironmentFile=. The variables live only in
# this process (and the binary it exec's), never in your interactive shell.
#
#   cp deploy/scheduleur.env.example scheduleur.env   # then edit it
#   ./run.sh                                           # uses ./scheduleur.env
#   ./run.sh path/to/other.env                         # or a different file
set -euo pipefail
cd "$(dirname "$0")"

ENV_FILE="${1:-scheduleur.env}"
if [ -f "$ENV_FILE" ]; then
  set -a            # export everything sourced next
  . "$ENV_FILE"
  set +a
else
  echo "note: $ENV_FILE not found — running with built-in defaults" >&2
fi

BIN=target/release/scheduleur
[ -x "$BIN" ] || BIN=target/debug/scheduleur
exec "$BIN"          # exec: no lingering shell; signals go straight to the binary
