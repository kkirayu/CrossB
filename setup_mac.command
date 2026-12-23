#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

chmod +x "$SCRIPT_DIR/setup_unix.sh" "$SCRIPT_DIR/check_env.py" "$SCRIPT_DIR/configure_env.py" "$SCRIPT_DIR/clean_stop.py" 2>/dev/null || true

set +e
bash "$SCRIPT_DIR/setup_unix.sh" "$@"
RC=$?
set -e

if [ "$#" -eq 0 ] && [ -t 0 ]; then
  echo ""
  if [ "$RC" -eq 0 ]; then
    read -r -p "Setup selesai. Tekan Enter untuk menutup jendela ini..." _
  else
    read -r -p "Setup berhenti dengan kode $RC. Tekan Enter untuk menutup..." _
  fi
fi

exit "$RC"
