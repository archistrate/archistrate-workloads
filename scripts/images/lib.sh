# shellcheck shell=bash
# ---------------------------------------------------------------------------
# Workload image helpers (docs/adr/0002-workload-images.md). Every unit or
# example that builds images lists them in an images.yaml:
#   images:
#     - name, repository, context, dockerfile, inputs: [repo paths]
#
#   img_files                         every images.yaml in the repo
#   img_names <images.yaml>           the image names it declares
#   img_field <images.yaml> <name> <field>
#   img_tag <images.yaml> <name> [rev] inputs-<12 hex>: SHA-256 of "<path> <git object id>"
#                                     of every input at <rev> (HEAD), sorted. Squash
#                                     merges keep the trees, so main reuses branch images.
#   img_digest <ref>                  the manifest-list digest of <ref>, empty if absent
#   img_pinned <dir> <repository>     the digest manifests/kustomization.yaml pins, empty if none
# Needs: git, yq (mikefarah), and crane or docker buildx (with registry login).
# ---------------------------------------------------------------------------

IMG_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

img_die() { printf 'Error: %s\n' "$*" >&2; exit 1; }

img_files() {
  git -C "$IMG_ROOT" ls-files --cached --others --exclude-standard '*images.yaml' | sed "s|^|$IMG_ROOT/|"
}

img_names() { yq -r '.images[].name' "$1"; }

img_field() { yq -r ".images[] | select(.name == \"$2\") | .$3" "$1"; }

img_inputs() { yq -r ".images[] | select(.name == \"$2\") | .inputs[]" "$1" | LC_ALL=C sort; }

img_tag() {
  local file="$1" name="$2" rev="${3:-HEAD}" path id lines=""
  while IFS= read -r path; do
    id="$(git -C "$IMG_ROOT" rev-parse --verify --quiet "$rev:$path")" \
      || img_die "$file: input '$path' of image '$name' does not exist at $rev."
    lines+="$path $id"$'\n'
  done < <(img_inputs "$file" "$name")
  [[ -n "$lines" ]] || img_die "$file: image '$name' has no inputs."
  printf 'inputs-%s\n' "$(printf '%s' "$lines" | sha256sum | cut -c1-12)"
}

img_digest() {
  local ref="$1"
  if command -v crane >/dev/null 2>&1; then
    crane digest "$ref" 2>/dev/null || true
  else
    docker buildx imagetools inspect "$ref" --format '{{json .Manifest}}' 2>/dev/null | jq -r '.digest // empty' || true
  fi
}

img_pinned() {
  local kust="$1/manifests/kustomization.yaml"
  [[ -f "$kust" ]] || return 0
  yq -r ".images[]? | select(.name == \"$2\") | .digest // \"\"" "$kust"
}
