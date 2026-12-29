#!/bin/sh
# Fresh per-user installation only. Run from the repository on macOS.
set -eu
umask 077
root="$HOME/Library/Application Support/T3Orchestrator"
label=local.t3-orchestrator
plist="$HOME/Library/LaunchAgents/$label.plist"
domain="gui/$(id -u)"
test "$(uname)" = Darwin
test "$#" -le 1 || { echo "Usage: ./install-macos.sh [/private/config.toml]" >&2; exit 2; }
if test -e "$root" || test -e "$plist" || launchctl print "$domain/$label" >/dev/null 2>&1; then
    echo "Existing installation. Stop and review before replacing it." >&2
    exit 1
fi
mkdir -p "$HOME/Library/LaunchAgents"
mkdir -m 700 "$root"
if test "$#" = 1; then install -m 600 "$1" "$root/config.toml"; fi
export UV_PROJECT_ENVIRONMENT="$root/venv"
uv sync --frozen --no-dev --no-editable --python 3.12
"$root/venv/bin/python" -I - "$root" "$plist" "$label" <<'PY'
import plistlib,sys
from pathlib import Path
from t3_orchestrator.upstream import Config
from t3_orchestrator.macos import verify_server, write_scoped_config
root,plist=map(Path,sys.argv[1:3])
if not (root/"config.toml").exists():
    write_scoped_config(root/"config.toml")
config=Config.load(root/"config.toml")
endpoint=config.environments[config.primary]
if len(config.environments)!=1 or endpoint.token_env!="T3_TOKEN_MAC_KEYCHAIN":
    raise ValueError("requires a single local Keychain endpoint")
verify_server(endpoint.url)
wrapper=root/"orchestrator"
wrapper.write_text("""#!/bin/sh
set -eu
umask 077
root="$HOME/Library/Application Support/T3Orchestrator"
exec "$root/venv/bin/python" -I -c 'from t3_orchestrator.cli import main; main()' --config "$root/config.toml" --state "$root/state" "$@"
""")
wrapper.chmod(0o700)
with plist.open("xb") as out:
    plistlib.dump(dict(Label=sys.argv[3],ProgramArguments=[str(wrapper),"daemon"],
                      RunAtLoad=True,KeepAlive=True,ThrottleInterval=15,ProcessType="Background",
                      WorkingDirectory=str(root),StandardOutPath="/dev/null",StandardErrorPath="/dev/null"),out)
PY
plutil -lint "$plist"
"$root/orchestrator" dashboard > /dev/null
launchctl bootstrap "$domain" "$plist"
echo "Installed. Run \"$root/orchestrator\" authorize to grant T3 access."
