#!/usr/bin/env bash
# Print the images to build as a JSON array for the images workflow's build
# matrix: [{"file","name","repository","context","dockerfile","tag","warm"}].
#
#   plan.sh                       images whose inputs tag doesn't exist yet (branches)
#   plan.sh --warm <before-rev>   images whose inputs tag changed since <before-rev>
#                                 (main): rebuilt into the build cache only, never
#                                 pushed, so new branches start from a warm cache
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"
command -v yq >/dev/null || img_die "yq is required."
before=""
if [[ "${1:-}" == "--warm" ]]; then
  before="${2:?usage: plan.sh [--warm <before-rev>]}"
fi
entries=()
while IFS= read -r file; do
  while IFS= read -r name; do
    repo="$(img_field "$file" "$name" repository)"
    tag="$(img_tag "$file" "$name")"
    warm=false
    if [[ -n "$before" ]]; then
      # A missing input at <before-rev> (a new image) fails img_tag: treat as changed.
      if [[ "$(img_tag "$file" "$name" "$before" 2>/dev/null || true)" == "$tag" ]]; then
        echo "unchanged: $repo:$tag" >&2
        continue
      fi
      echo "to warm: $repo:$tag" >&2
      warm=true
    elif [[ -n "$(img_digest "$repo:$tag")" ]]; then
      echo "exists: $repo:$tag" >&2
      continue
    else
      echo "to build: $repo:$tag" >&2
    fi
    entries+=("$(jq -cn --arg file "${file#"$IMG_ROOT"/}" --arg name "$name" --arg repository "$repo" \
      --arg context "$(img_field "$file" "$name" context)" --arg dockerfile "$(img_field "$file" "$name" dockerfile)" \
      --arg tag "$tag" --argjson warm "$warm" '$ARGS.named')")
  done < <(img_names "$file")
done < <(img_files)
printf '%s\n' "${entries[@]}" | jq -cs 'map(select(. != null))'
