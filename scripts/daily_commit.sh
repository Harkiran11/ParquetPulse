#!/usr/bin/env bash
# daily_commit.sh : honest, human-in-the-loop daily cadence helper.
# It never creates commits for you; it reminds you and guides a clean atomic commit.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PLAN_FILE="$REPO_DIR/docs/COMMIT_PLAN.md"
LABEL="ParquetPulse"

usage() {
  cat <<'EOF'
Usage: scripts/daily_commit.sh <plan|commit|remind|install-reminder|uninstall-reminder>

  plan              Show the next unfinished step in docs/COMMIT_PLAN.md and today's git log.
  commit            Stage interactively (git add -p) and create one conventional commit.
  remind            Print a macOS notification reminder (used by launchd).
  install-reminder  Install a launchd job that calls `remind` daily at 10:00 local time.
  uninstall-reminder Remove that launchd job.
EOF
}

plan() {
  echo "== Recent commits =="
  git -C "$REPO_DIR" log --oneline -5
  echo
  echo "== Next planned steps (first unchecked boxes) =="
  if [[ -f "$PLAN_FILE" ]]; then
    grep -n '^\- \[ \]' "$PLAN_FILE" | head -10 || true
  else
    echo "No $PLAN_FILE found."
  fi
  echo
  echo "== Working tree =="
  git -C "$REPO_DIR" status --short
}

commit_interactive() {
  cd "$REPO_DIR"
  if [[ -z "$(git status --porcelain)" ]]; then
    echo "Working tree is clean. Implement one focused change first."
    exit 0
  fi
  "$0" plan
  echo
  git add -p
  printf 'Commit message (conventional prefix, e.g. feat: add ...): '
  read -r message
  if [[ -z "$message" ]]; then
    echo "Aborted: empty message."
    exit 1
  fi
  git commit -m "$message"
  echo "Committed. Run the quality gates before pushing:"
  echo "  ruff check . && ruff format --check . && mypy src && pytest && (cd web && npm run build)"
}

remind() {
  osascript -e "display notification \"Time for one focused ParquetPulse commit. Run scripts/daily_commit.sh plan\" with title \"$LABEL\"" 2>/dev/null \
    || echo "$LABEL: time for one focused commit. Run scripts/daily_commit.sh plan"
}

PLIST="$HOME/Library/LaunchAgents/com.parquetpulse.daily-commit.plist"

install_reminder() {
  mkdir -p "$HOME/Library/LaunchAgents"
  cat > "$PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>com.parquetpulse.daily-commit</string>
  <key>ProgramArguments</key>
  <array>
    <string>/bin/bash</string>
    <string>-lc</string>
    <string>"$REPO_DIR/scripts/daily_commit.sh remind"</string>
  </array>
  <key>StartCalendarInterval</key>
  <dict>
    <key>Hour</key>
    <integer>10</integer>
    <key>Minute</key>
    <integer>0</integer>
  </dict>
  <key>RunAtLoad</key>
  <false/>
</dict>
</plist>
EOF
  launchctl unload "$PLIST" 2>/dev/null || true
  launchctl load "$PLIST"
  echo "Installed daily 10:00 reminder: $PLIST"
}

uninstall_reminder() {
  if [[ -f "$PLIST" ]]; then
    launchctl unload "$PLIST" 2>/dev/null || true
    rm -f "$PLIST"
    echo "Removed $PLIST"
  else
    echo "No reminder installed."
  fi
}

case "${1:-plan}" in
  plan) plan ;;
  commit) commit_interactive ;;
  remind) remind ;;
  install-reminder) install_reminder ;;
  uninstall-reminder) uninstall_reminder ;;
  *) usage; exit 1 ;;
esac
