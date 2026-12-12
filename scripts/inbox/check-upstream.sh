#!/usr/bin/bash
# Standalone public-history comparison. Never touch the deployment or working tree.
set -euo pipefail
umask 077
cache=${XDG_CACHE_HOME:-"$HOME/.cache"}/picoclaw-upstream
mkdir -p "$cache"
cd "$cache"
# An empty HOME prevents Git's HTTP client from reading the user's .netrc.
export HOME="$cache" GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_TERMINAL_PROMPT=0
unset GIT_ASKPASS SSH_ASKPASS
git init --quiet --bare history.git
cd history.git
for source in upstream fork; do
    case $source in
        upstream) project=sipeed/picoclaw ;;
        fork) project=jaezdev/picoclaw-karbon ;;
    esac
    git -c credential.helper= fetch --quiet --no-tags --no-recurse-submodules \
        "https://github.com/$project.git" "+refs/heads/main:refs/heads/$source"
done
git merge-base fork upstream >/dev/null || { echo "No common history found" >&2; exit 1; }
# Skip merge commits and equivalent patches with different commit IDs.
pending=$(git rev-list --cherry-pick --right-only --no-merges fork...upstream)
upstream=$(git rev-parse --short=12 upstream)
fork=$(git rev-parse --short=12 fork)
hashes=()
if [[ -n "$pending" ]]; then
    mapfile -t hashes <<< "$pending"
fi
printf 'PicoClaw upstream/main=%s fork/main=%s pending=%d (non-merge, excluding equivalent patches)\n' "$upstream" "$fork" "${#hashes[@]}"
for (( i=0; i<${#hashes[@]}; i+=20 )); do
    batch=("${hashes[@]:i:20}")
    printf 'pending %s\n' "${batch[*]}" | sed -E 's/([a-f0-9]{12})[a-f0-9]{28}/\1/g'
done
