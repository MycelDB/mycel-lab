#!/usr/bin/env bash
set -euo pipefail
[[ $# == 2 ]]
spec=$(cd -- "$(dirname -- "$0")" && pwd)
base=$1
target=$2
sha=(sha256sum)
if [[ $(uname -s) == Darwin ]]; then sha=(shasum -a 256); fi
rev=08af7f19f89980b791f659ab9e0c17d41c63a38f
tree=e2ab6924667444f7a997e6b9896ed5213a96e25e
test "$(git -C "$base" rev-parse HEAD)" = "$rev"
test "$(git -C "$base" rev-parse 'HEAD^{tree}')" = "$tree"
test -z "$(git -C "$base" status --porcelain)"
mkdir -- "$target"
git -C "$base" archive --format=tar "$rev" | tar -xf - -C "$target"
cd "$target"
git apply --check "$spec/overlay.patch"
git apply "$spec/overlay.patch"
"${sha[@]}" -c "$spec/source-files.sha256" >/dev/null
# git archive + the reviewed patch must produce precisely the frozen file set.
cmp <(LC_ALL=C find . -type f | LC_ALL=C sort) <(cut -c 67- "$spec/source-files.sha256" | LC_ALL=C sort)
