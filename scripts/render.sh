#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# Render every unit and example for the given environments, then validate the
# output with kubeconform (portability rule 1: kind, dev and prod from the
# first PR, even though only kind is deployed).
#
#   Units:    {apps,agents,mcp,harnesses,services,systems}/<unit>/deploy/
#             A unit with deploy/ must have deploy/envs/<env>/ for EVERY env.
#             envs/<env>/kustomization.yaml -> kubectl kustomize
#             deploy/chart/ + envs/<env>/values.yaml -> helm template
#             otherwise the YAML files in envs/<env>/
#   Examples: examples/<NN-name>/{prereq,manifests}/ (kustomization.yaml if
#             present). Examples are kind-only, so the same files are rendered
#             for every env; manifests/envs/<env>/ wins if an example has it.
#             A kustomize Component below manifests/ (an optional part that
#             deploy.sh adds to the Application) is rendered once more, with it.
#
# Usage: scripts/render.sh [env...]          (default: kind dev prod)
# Output: .render/<env>/<path>.yaml (gitignored)
# Needs: kubectl, helm (only for charts), kubeconform.
# ---------------------------------------------------------------------------
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="$ROOT/.render"
ENVS=("$@")
(( ${#ENVS[@]} )) || ENVS=(kind dev prod)
SCHEMAS=(
  -schema-location default
  -schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json'
)

command -v kubectl >/dev/null || { echo "Error: kubectl is required." >&2; exit 1; }
command -v kubeconform >/dev/null || { echo "Error: kubeconform is required." >&2; exit 1; }

render_dir() { # <dir> -> stdout
  local dir="$1" f
  if [[ -f "$dir/kustomization.yaml" ]]; then
    kubectl kustomize "$dir"
  else
    while IFS= read -r f; do printf -- '---\n'; cat "$f"; done \
      < <(find "$dir" -type f \( -name '*.yaml' -o -name '*.yml' \) | sort)
  fi
}

# render_with_component <example dir> <component dir name> -> stdout: what Argo CD
# renders with source.kustomize.components, on a copy.
render_with_component() {
  local copy; copy="$(mktemp -d)"
  tar -C "$1" --exclude=./crates --exclude=./console --exclude=./experiments -cf - . | tar -C "$copy" -xf -
  printf 'components:\n  - %s\n' "$2" >>"$copy/manifests/kustomization.yaml"
  kubectl kustomize "$copy/manifests"
  rm -rf "$copy"
}

rendered=0 errors=0
rm -rf "$OUT"
for env in "${ENVS[@]}"; do
  mkdir -p "$OUT/$env"

  for deploy in "$ROOT"/{apps,agents,mcp,harnesses,services,systems}/*/deploy; do
    [[ -d "$deploy" ]] || continue
    unit="${deploy#"$ROOT"/}"; unit="${unit%/deploy}"
    envdir="$deploy/envs/$env"
    target="$OUT/$env/${unit//\//_}.yaml"
    if [[ ! -d "$envdir" ]]; then
      echo "Error: $unit has no deploy/envs/$env/ (every unit ships kind, dev and prod)." >&2
      errors=$((errors + 1)); continue
    fi
    if [[ -f "$envdir/kustomization.yaml" ]]; then
      kubectl kustomize "$envdir" >"$target"
    elif [[ -d "$deploy/chart" ]]; then
      command -v helm >/dev/null || { echo "Error: helm is required for $unit." >&2; exit 1; }
      helm template "$(basename "$unit")" "$deploy/chart" -f "$envdir/values.yaml" >"$target"
    else
      render_dir "$envdir" >"$target"
    fi
    rendered=$((rendered + 1))
  done

  for example in "$ROOT"/examples/[0-9][0-9]-*/; do
    [[ -d "$example" ]] || continue
    name="$(basename "$example")"
    for part in prereq manifests; do
      dir="$example$part"
      [[ "$part" == manifests && -d "$dir/envs/$env" ]] && dir="$dir/envs/$env"
      [[ -d "$dir" ]] || continue
      render_dir "$dir" >"$OUT/$env/examples_${name}_$part.yaml"
      rendered=$((rendered + 1))
    done
    for component in "$example"manifests/*/kustomization.yaml; do
      grep -qs '^kind: Component$' "$component" || continue
      part="$(basename "$(dirname "$component")")"
      render_with_component "$example" "$part" >"$OUT/$env/examples_${name}_manifests_$part.yaml"
      rendered=$((rendered + 1))
    done
  done
done

echo "==> Rendered $rendered bundle(s) for: ${ENVS[*]}"
(( errors == 0 )) || { echo "Error: $errors unit(s) failed to render." >&2; exit 1; }
(( rendered > 0 )) || exit 0

echo "==> kubeconform (strict; CRDs without a published schema are skipped and listed)"
kubeconform -strict -summary -ignore-missing-schemas -output text "${SCHEMAS[@]}" "$OUT"
