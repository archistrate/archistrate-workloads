#!/usr/bin/env bash
# Pin the images of a unit or example: compute each image's inputs tag at HEAD,
# wait until the images workflow has pushed it, and write its digest into
# <dir>/manifests/kustomization.yaml (kustomize `images:` with `digest:`).
# Commit the result: CI's `images` check requires it (docs/adr/0002-workload-images.md).
#
#   scripts/images/pin.sh examples/11-kafka-markets [--no-wait]
# Needs: git, yq, crane or docker buildx, and a GHCR login that can read the
# packages (e.g. `gh auth token | crane auth login ghcr.io -u <you> --password-stdin`).
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"
dir="$(cd "${1:?usage: pin.sh <dir> [--no-wait]}" && pwd)"
wait=1; [[ "${2:-}" == "--no-wait" ]] && wait=0
file="$dir/images.yaml"
kust="$dir/manifests/kustomization.yaml"
[[ -f "$file" ]] || img_die "$file not found."
[[ -f "$kust" ]] || img_die "$kust not found."
command -v yq >/dev/null || img_die "yq is required."

while IFS= read -r name; do
  repo="$(img_field "$file" "$name" repository)"
  mapfile -t inputs < <(img_inputs "$file" "$name")
  if [[ -n "$(git -C "$IMG_ROOT" status --porcelain -- "${inputs[@]}")" ]]; then
    echo "Warning: inputs of '$name' have uncommitted changes; the tag reflects HEAD. Commit and push first." >&2
  fi
  tag="$(img_tag "$file" "$name")"
  echo "==> $name: $repo:$tag" >&2
  deadline=$((SECONDS + 3600))
  while :; do
    digest="$(img_digest "$repo:$tag")"
    [[ -n "$digest" ]] && break
    (( wait )) || img_die "$repo:$tag does not exist (push the branch; the images workflow builds it)."
    (( SECONDS < deadline )) || img_die "$repo:$tag did not appear within an hour."
    echo "    waiting for the images workflow to push $tag ..." >&2
    sleep 30
  done
  REPO="$repo" DIGEST="$digest" yq -i '
    .images = ((.images // []) | map(select(.name != strenv(REPO))) + [{"name": strenv(REPO), "digest": strenv(DIGEST)}])' "$kust"
  echo "    pinned $repo@$digest" >&2
done < <(img_names "$file")
