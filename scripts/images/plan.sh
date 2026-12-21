#!/usr/bin/env bash
# Print the images whose inputs tag doesn't exist yet, as a JSON array for the
# images workflow's build matrix: [{"file","name","repository","context","dockerfile","tag"}].
set -euo pipefail
# shellcheck source=lib.sh
source "$(dirname "$0")/lib.sh"
command -v yq >/dev/null || img_die "yq is required."
entries=()
while IFS= read -r file; do
  while IFS= read -r name; do
    repo="$(img_field "$file" "$name" repository)"
    tag="$(img_tag "$file" "$name")"
    if [[ -n "$(img_digest "$repo:$tag")" ]]; then
      echo "exists: $repo:$tag" >&2
      continue
    fi
    echo "to build: $repo:$tag" >&2
    entries+=("$(jq -cn --arg file "${file#"$IMG_ROOT"/}" --arg name "$name" --arg repository "$repo" \
      --arg context "$(img_field "$file" "$name" context)" --arg dockerfile "$(img_field "$file" "$name" dockerfile)" \
      --arg tag "$tag" '$ARGS.named')")
  done < <(img_names "$file")
done < <(img_files)
printf '%s\n' "${entries[@]}" | jq -cs 'map(select(. != null))'
