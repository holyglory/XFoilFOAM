# Sourced by native retention checks. Staged source bundles require Python 3.13.
python="$PWD/.venv/bin/python"
if [ ! -x "$python" ] || ! "$python" -IB -c 'import sys; sys.exit(sys.version_info[:2] != (3, 13))'; then
  common=$(git rev-parse --path-format=absolute --git-common-dir)
  python="${common%/*}/.venv/bin/python"
fi
test -x "$python"
"$python" -IB -c 'import sys; sys.exit("Retention staged modules require Python 3.13") if sys.version_info[:2] != (3, 13) else None'
