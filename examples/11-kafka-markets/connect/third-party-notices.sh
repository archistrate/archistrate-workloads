#!/usr/bin/env bash
# Write the third-party notices of the ClickHouse sink's jar into <out>, and fail if the jar
# bundles anything that <libraries.tsv> doesn't list (docs/adr/0002-workload-images.md,
# decision 8). Runs in the image build.
# Usage: third-party-notices.sh <plugin dir> <libraries.tsv> <license dir> <out>
set -euo pipefail
plugin="${1:?}" libraries="${2:?}" licenses="${3:?}" out="${4:?}"
jar="$(find "$plugin/lib" -name '*.jar')"
[[ -f "$jar" ]] || { echo "Error: expected one jar in $plugin/lib, found: ${jar:-none}" >&2; exit 1; }
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir -p "$out"
unzip -q "$jar" 'META-INF/*' -d "$work"
unzip -Z1 "$jar" >"$work/files"
listed() { sed -e '/^#/d' "$libraries"; }

# 1. Every Maven artifact with metadata in the jar.
: >"$work/versions"
while read -r p; do
  tr -d '\r' <"$p" | awk -F= '$1 == "groupId" { g = $2 } $1 == "artifactId" { a = $2 } $1 == "version" { v = $2 } END { print g ":" a "\t" v }'
done < <(find "$work/META-INF/maven" -name pom.properties) | sort -u >"$work/versions"
unknown="$(cut -f1 "$work/versions" | grep -vxFf <(listed | cut -f1) || true)"
# 2. Every package directory, with those of the multi-release part. Files at the top and in
#    OSGI-INF are metadata.
packages="$(listed | cut -f3 | tr ' ' '\n' | sed '/^$/d')"
unknown+="${unknown:+$'\n'}$(sed -E 's#^META-INF/versions/[0-9]+/##' "$work/files" | grep '/[^/]\+$' | grep -v '^\(META\|OSGI\)-INF/' | xargs -d '\n' dirname | sort -u \
  | awk -v packages="$packages" 'BEGIN { n = split(packages, p, "\n") }
      { for (i = 1; i <= n; i++) if (index($0 "/", p[i] "/") == 1 || index(p[i] "/", $0 "/") == 1) next; print $0 }')"
if [[ -n "$unknown" ]]; then
  printf 'Error: %s bundles what %s does not list. Check the license, then list it:\n%s\n' "${jar##*/}" "${libraries##*/}" "$unknown" >&2
  exit 1
fi

{
  printf 'artifact\tversion\tlicense\n'
  listed | awk -F'\t' 'NR == FNR { v[$1] = $2; next } { print $1 "\t" (v[$1] != "" ? v[$1] : $4) "\t" $2 }' "$work/versions" -
} >"$out/JAVA-LIBRARIES.tsv"
cp "$plugin/doc/LICENSE" "$out/LICENSE-clickhouse-kafka-connect.txt"
cp "$licenses"/* "$out/"
for f in "$work"/META-INF/*LICENSE* "$work"/META-INF/*NOTICE*; do cp "$f" "$out/jar-$(basename "$f")"; done
echo "$(($(wc -l <"$out/JAVA-LIBRARIES.tsv") - 1)) libraries, licenses: $(tail -n +2 "$out/JAVA-LIBRARIES.tsv" | cut -f3 | sort -u | paste -sd, | sed 's/,/, /g')"
