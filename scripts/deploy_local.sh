#!/usr/bin/env bash
set -euo pipefail

common_dir="$(git rev-parse --path-format=absolute --git-common-dir)"
CHECKOUT="${FRSHTY_CHECKOUT:-$(dirname "$common_dir")}"

if [ "$(git -C "$CHECKOUT" rev-parse --abbrev-ref HEAD)" != "main" ]; then
  echo "deploy: $CHECKOUT is not on main" >&2
  exit 1
fi
if [ -n "$(git -C "$CHECKOUT" diff --name-only --diff-filter=U)" ]; then
  echo "deploy: $CHECKOUT holds unmerged files" >&2
  exit 1
fi

git -C "$CHECKOUT" fetch origin main
target="$(git -C "$CHECKOUT" rev-parse --verify origin/main^{commit})"
if ! git -C "$CHECKOUT" merge-tree --write-tree HEAD "$target" >/dev/null; then
  echo "deploy: origin/main does not merge cleanly into $CHECKOUT; resolve it in a throwaway worktree" >&2
  exit 1
fi
clobbered="$(python3 - "$CHECKOUT" "$target" <<'PY'
import subprocess, sys
from pathlib import PurePosixPath

def paths(*args):
    out = subprocess.run(["git", "-C", sys.argv[1], *args], capture_output=True, text=True, check=True).stdout
    return {PurePosixPath(p) for p in out.split("\0") if p}

changed = paths("diff", "-z", "--name-only", "HEAD", sys.argv[2])
parents = {parent for path in changed for parent in path.parents}
for path in sorted(paths("ls-files", "-z", "--others", "--ignored", "--exclude-standard")):
    if path in parents or path in changed or changed & set(path.parents):
        print(path)
PY
)"
if [ -n "$clobbered" ]; then
  echo "deploy: origin/main would overwrite untracked files in $CHECKOUT:" >&2
  echo "$clobbered" >&2
  exit 1
fi
if ! git -C "$CHECKOUT" merge-base --is-ancestor "$target" HEAD; then
  git -C "$CHECKOUT" merge --no-edit "$target"
fi
git -C "$CHECKOUT" merge-base --is-ancestor "$target" HEAD

if [ -f "$CHECKOUT/config/name_guard_terms.tsv" ]; then
  git -C "$CHECKOUT" config core.hooksPath "$CHECKOUT/scripts/git-hooks"
else
  echo "deploy: $CHECKOUT/config/name_guard_terms.tsv is missing; the pre-push name guard is not installed" >&2
fi

python3 "$CHECKOUT/scripts/instance.py" deploy
echo "$target" > "$(git -C "$CHECKOUT" rev-parse --path-format=absolute --git-common-dir)/frshty-deployed"
echo "deploy: $CHECKOUT at $(git -C "$CHECKOUT" rev-parse --short HEAD), instance containers deployed"
