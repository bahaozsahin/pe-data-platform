#!/bin/sh
# docker compose for the disposable verification stack. Never touches the pe-data-platform project.
set -e
project=${VERIFY_PROJECT:-pe-verify}
case "$project" in
  pe-verify*) ;;
  *) echo "VERIFY_PROJECT must start with pe-verify, got '$project'" >&2; exit 2 ;;
esac
skill=.claude/skills/verify-pe-data-platform
[ -f "$skill/compose.verify.yml" ] || { echo "Run from the repo root" >&2; exit 2; }
# Git Bash would otherwise rewrite container paths such as /app.
MSYS_NO_PATHCONV=1 exec docker compose -p "$project" \
  -f docker-compose.yml -f "$skill/compose.verify.yml" "$@"
