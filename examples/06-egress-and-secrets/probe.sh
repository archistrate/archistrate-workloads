# shellcheck shell=bash
# ---------------------------------------------------------------------------
# Probes for verify.sh: sandboxes that do what the Agent wouldn't. A probe is a raw
# Substrate actor (no kagent, no model) on this example's WorkerPool that runs
# probe/*.sh. Its egress policy is compiled from manifests/egress.yaml the way kagent
# does it (egress_policy), so a probe has exactly what the EgressPolicy grants; verify.sh
# compares it with the policy of the Agent's own actor.
#
#   egress_policy             Substrate's form of manifests/egress.yaml, as JSON
#   probe_actor <name> <atespace> <kind> <egress policy JSON>
#                        run the probe as actor <atespace>/probe-<name>-<random>; prints
#                        its PROBE and SCAN lines. kind: full, or site (only the calls to
#                        the granted site). The name is new each time: `kubectl ate logs`
#                        also returns the lines of earlier actors with the same name
#   probe_pod                 the ungranted requests from an ordinary pod
#   probe_cleanup             delete every probe object (idempotent)
#   probe_leftovers           one line per probe object that still exists
#
# As ate-system/substrate-admin (_lib/substrate.sh): call ex_ate_login first.
# ---------------------------------------------------------------------------

# An atespace that may not use this example's Secret; it exists only during its probe.
PROBE_OTHER_ATESPACE="$EX_NAMESPACE-other"
PROBE_POD="probe-pod"
# Holds no credential. checks.sh creates it for one probe.
PROBE_SECRET="probe-secret"

egress_policy() {
  yq -o=json "$EX_DIR/manifests/egress.yaml" | jq -c --arg ns "$EX_NAMESPACE" '{rules: [.spec.destinations[]
    | (.origin | capture("^https://(?<host>[^:/]+)(:(?<port>[0-9]+))?$")) as $o
    | {https: {hostnames: [$o.host], ports: {numbers: [($o.port // "443" | tonumber)]},
               effects: {replaceHeaders: [.authentication | {header, prefix,
                 credentialUri: "ate-secret://k8s.io/default/\($ns)/\(.secretKeyRef.name)/\(.secretKeyRef.key)"}]}}}]}'
}

# A string shaped like a token, planted to prove that a scan finds one.
new_decoy() { od -An -N16 -tx8 /dev/urandom | awk '{printf "eyJkZWNveSI6dHJ1ZX0.%s.%s", $1, $2}'; }

_probe_env() { # <kind> <decoy>
  local other_ip cluster_ip
  other_ip="$(getent ahostsv4 example.com | awk 'NR==1 {print $1}')"
  cluster_ip="$(kubectl -n default get service kubernetes -o jsonpath='{.spec.clusterIP}')"
  [[ -n "$other_ip" && -n "$cluster_ip" ]] || { echo "    cannot look up example.com or the API server's address" >&2; return 1; }
  jq -cn --arg kind "$1" --arg decoy "$2" --arg site "$SITE_HOST" --arg other "$other_ip" --arg cluster "$cluster_ip" \
    '{PROBE_KIND: $kind, DECOY: $decoy, SITE_HOST: $site, OTHER_IP: $other, CLUSTER_IP: $cluster} | to_entries | map({name: .key, value})'
}

_probe_template() { # <name> <atespace> <env JSON>
  jq -n --arg name "$1" --arg atespace "$2" --argjson env "$3" --arg image "$CURL_IMAGE" --arg pool "$AGENT" --arg ns "$EX_NAMESPACE" \
    --arg script "$(cat "$EX_DIR"/probe/{requests,actor,scan}.sh; echo 'echo "PROBE done"; sleep 600')" '{
      metadata: {$atespace, $name},
      workerSelector: {matchLabels: {"kagent.dev/worker-pool-name": $pool, "kagent.dev/worker-pool-namespace": $ns}},
      containers: [{name: "probe", $image, command: ["sh", "-c", $script],
                    env: ($env + [{name: "CURL_CA_BUNDLE", value: "/run/egress/trust-bundle.pem"}]),
                    volumeMounts: [{name: "egress-trust", mountPath: "/run/egress"}]}],
      volumes: [{name: "egress-trust", systemInfo: {dataSources: [
                  {trustBundle: {names: ["egress-mitm.ate.dev"], path: "trust-bundle.pem"}}]}}],
      resources: {limits: {cpuMillicores: 500, memoryBytes: 134217728}},
      snapshotConfig: {goldenSnapshotConfig: {mode: "GOLDEN_SNAPSHOT_MODE_DISABLED"}}
    }'
}

# _probe_objects <atespace>: "<kind> <name>" of each probe object, actors first.
_probe_objects() {
  local kind objects
  for kind in actor actor-template; do
    objects="$(ex_ate_objects "$kind" "$1")" || return 1
    [[ -z "$objects" ]] || jq -r --arg k "$kind" \
      '.metadata.name // "" | select(startswith("probe-")) | "\($k) \(.)"' <<<"$objects"
  done
}

_probe_atespace_exists() { ex_ate get atespace "$PROBE_OTHER_ATESPACE" >/dev/null 2>&1; }

probe_actor() {
  local name atespace="$2" env dir log="" lines="" deadline rc=1
  name="probe-$1-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
  env="$(_probe_env "$3" "$PROBE_DECOY")" || return 1
  dir="$(mktemp -d "$TMP/probe.XXXXXX")"  # in the caller's directory, which an interrupt also removes
  _probe_template "$name" "$atespace" "$env" >"$dir/template.json"
  printf '%s' "$4" >"$dir/egress.json"
  [[ "$atespace" == "$EX_NAMESPACE" ]] || _probe_atespace_exists || ex_ate create atespace "$atespace" >/dev/null
  if ex_ate create actor-template -f "$dir/template.json" >/dev/null \
     && ex_ate create actor "$name" -a "$atespace" --template "$name" >/dev/null \
     && ex_ate create egress-policy "$name" -a "$atespace" -f "$dir/egress.json" >/dev/null \
     && ex_ate resume actor "$name" -a "$atespace" >/dev/null; then
    deadline=$((SECONDS + 180))
    while (( SECONDS < deadline )); do
      log="$(ex_ate logs actor "$name" -a "$atespace" 2>/dev/null || true)"
      lines="$(jq -Rr 'fromjson? | .message // empty | select(startswith("PROBE ") or startswith("SCAN "))' <<<"$log")"
      if grep -q '^PROBE done$' <<<"$lines"; then rc=0; break; fi
      sleep 2
    done
  fi
  rm -rf "$dir"
  probe_cleanup || rc=1
  (( rc == 0 )) || echo "    probe actor $atespace/$name failed: ${lines:-no output}" >&2
  # The whole log, for the caller's search; only then the lines.
  printf '%s\n' "$log" >"$TMP/$1.log"
  printf '%s\n' "$lines"
  return "$rc"
}

probe_pod() {
  local rc=0 env
  env="$(_probe_env pod "")" || return 1
  kubectl -n "$EX_NAMESPACE" delete pod "$PROBE_POD" --ignore-not-found --wait=true >/dev/null
  jq -n --arg name "$PROBE_POD" --arg image "$CURL_IMAGE" --arg key "$EX_NAME_LABEL" --arg ex "$EX_NAME" --argjson env "$env" \
    --arg script "$(cat "$EX_DIR/probe/requests.sh"; echo ungranted)" '{
      apiVersion: "v1", kind: "Pod", metadata: {$name, labels: {($key): $ex}},
      spec: {restartPolicy: "Never", automountServiceAccountToken: false,
             securityContext: {runAsNonRoot: true, runAsUser: 100, seccompProfile: {type: "RuntimeDefault"}},
             containers: [{name: "probe", $image, command: ["sh", "-c", $script], $env,
                           securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: ["ALL"]}}}]}
    }' | kubectl -n "$EX_NAMESPACE" apply -f - >/dev/null
  kubectl -n "$EX_NAMESPACE" wait pod "$PROBE_POD" --for=jsonpath='{.status.phase}'=Succeeded --timeout=180s >/dev/null || rc=1
  kubectl -n "$EX_NAMESPACE" logs "$PROBE_POD" || rc=1
  kubectl -n "$EX_NAMESPACE" delete pod "$PROBE_POD" --ignore-not-found --wait=true >/dev/null
  return "$rc"
}

probe_cleanup() {
  local atespace kind name objects
  # --grace-period=1: the probe's shell ignores SIGTERM.
  kubectl -n "$EX_NAMESPACE" delete "pod/$PROBE_POD" "secret/$PROBE_SECRET" --ignore-not-found --grace-period=1 >/dev/null || return 1
  for atespace in "$EX_NAMESPACE" "$PROBE_OTHER_ATESPACE"; do
    [[ "$atespace" == "$EX_NAMESPACE" ]] || _probe_atespace_exists || continue
    objects="$(_probe_objects "$atespace")" || return 1
    while read -r kind name; do
      [[ -z "$kind" ]] || ex_ate delete "$kind" "$name" -a "$atespace" >/dev/null || return 1
    done <<<"$objects"
    [[ "$atespace" == "$EX_NAMESPACE" ]] || ex_ate delete atespace "$atespace" >/dev/null || return 1
  done
}

probe_leftovers() {
  local objects
  if objects="$(_probe_objects "$EX_NAMESPACE")"; then
    [[ -z "$objects" ]] || sed "s| | $EX_NAMESPACE/|; s|^|substrate |" <<<"$objects"
  else
    echo "substrate atespace $EX_NAMESPACE: query failed"
  fi
  if _probe_atespace_exists; then echo "substrate atespace $PROBE_OTHER_ATESPACE"; fi
}
