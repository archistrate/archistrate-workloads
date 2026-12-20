#!/usr/bin/env bash
# Lint the whole repo with shellcheck and yamllint (the same checks CI runs).
set -euo pipefail
cd "$(dirname "$0")/.."

for tool in shellcheck yamllint; do
  command -v "$tool" >/dev/null || { echo "Error: $tool is required." >&2; exit 1; }
done

mapfile -t scripts < <(git ls-files --cached --others --exclude-standard '*.sh')
echo "==> shellcheck (${#scripts[@]} files)"
(( ${#scripts[@]} == 0 )) || shellcheck -x "${scripts[@]}"

echo "==> yamllint"
yamllint --strict .
