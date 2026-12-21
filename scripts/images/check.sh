#!/usr/bin/env bash
# CI gate for workload images (docs/adr/0002-workload-images.md):
#   1. every path a Dockerfile COPYs from the build context is an input in images.yaml;
#   2. <dir>/manifests/kustomization.yaml pins each image by digest, and that digest is
#      the digest of the image's current inputs tag in the registry.
# The fix for 2 is `scripts/images/pin.sh <dir>` (after the images workflow ran).
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"
command -v yq >/dev/null || img_die "yq is required."
failures=0
fail() { printf '  FAIL %s\n' "$*" >&2; failures=$((failures + 1)); }

covered() { # <path> <inputs...>
  local p="${1%/}" i; shift
  for i in "$@"; do
    [[ "$p" == "$i" || "$p" == "$i"/* ]] && return 0
  done
  return 1
}

while IFS= read -r file; do
  dir="$(dirname "$file")"
  rel="${dir#"$IMG_ROOT"/}"
  while IFS= read -r name; do
    repo="$(img_field "$file" "$name" repository)"
    dockerfile="$IMG_ROOT/$(img_field "$file" "$name" dockerfile)"
    mapfile -t inputs < <(img_inputs "$file" "$name")
    echo "==> $rel: $name" >&2
    [[ -f "$dockerfile" ]] || { fail "$name: Dockerfile $dockerfile not found"; continue; }
    covered "${dockerfile#"$IMG_ROOT"/}" "${inputs[@]}" || fail "$name: the Dockerfile itself is not an input"
    while read -r -a words; do
      srcs=()
      for w in "${words[@]:1}"; do [[ "$w" == --* ]] || srcs+=("$w"); done
      (( ${#srcs[@]} > 1 )) || continue
      for src in "${srcs[@]:0:${#srcs[@]}-1}"; do
        covered "$src" "${inputs[@]}" || fail "$name: COPY $src is not covered by the inputs"
      done
    done < <(grep -E '^COPY ' "$dockerfile" | grep -v -- '--from=')
    tag="$(img_tag "$file" "$name")"
    want="$(img_digest "$repo:$tag")"
    have="$(img_pinned "$dir" "$repo")"
    if [[ -z "$want" ]]; then
      fail "$name: $repo:$tag is not in the registry yet (wait for the images workflow, then run scripts/images/pin.sh $rel)"
    elif [[ "$have" != "$want" ]]; then
      fail "$name: $rel/manifests pins '${have:-nothing}', the inputs tag $tag is $want (run scripts/images/pin.sh $rel)"
    else
      echo "  ok   $repo@$want ($tag)" >&2
    fi
  done < <(img_names "$file")
done < <(img_files)
(( failures == 0 )) || img_die "$failures image check(s) failed."
echo "==> images: all pinned to their inputs" >&2
