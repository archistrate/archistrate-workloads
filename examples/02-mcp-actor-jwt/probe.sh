# shellcheck shell=bash
# ---------------------------------------------------------------------------
# Probes for verify.sh: callers that ignore the Agent definition (layer 1).
#
# Only Substrate's egress gateway can mint actor JWTs, and only for a request
# from a running actor. So a probe is an actor too: raw Substrate objects (no
# kagent, no LLM) running probe/actor.sh on this example's WorkerPool, with an
# egress policy like the one kagent compiles from the RemoteMCPServer. Atespace
# and audience are free, so the route also gets genuine tokens it must refuse.
#
#   probe_actor <name> <atespace> <audience>
#                        run probe/actor.sh as actor <atespace>/probe-<name>-<random>;
#                        prints its "PROBE <request> <status> <answer>" lines. The
#                        name is new each time: `kubectl ate logs` also returns the
#                        lines of earlier actors with the same name
#   probe_pod            the same server and route from an ordinary pod in the
#                        example namespace, without a token; the same output
#   probe_cleanup        delete every probe object (idempotent)
#   probe_leftovers      one line per probe object that still exists
#
# As ate-system/substrate-admin (_lib/substrate.sh): call ex_ate_login first.
# ---------------------------------------------------------------------------

# An atespace no route trusts; it exists only while probe `other-atespace` runs.
PROBE_OTHER_ATESPACE="$EX_NAMESPACE-other"
PROBE_POD="probe-pod"

_probe_template() { # <name> <atespace>
  jq -n --arg name "$1" --arg atespace "$2" --arg image "$CURL_IMAGE" --rawfile script "$EX_DIR/probe/actor.sh" \
    --arg gateway "$GATEWAY_URL" --arg server "$SERVER_URL" --arg pool "$AGENT" --arg ns "$EX_NAMESPACE" '{
      metadata: {$atespace, $name},
      workerSelector: {matchLabels: {"kagent.dev/worker-pool-name": $pool, "kagent.dev/worker-pool-namespace": $ns}},
      containers: [{name: "probe", $image, command: ["sh", "-c", $script],
                    env: [{name: "GATEWAY_URL", value: $gateway}, {name: "SERVER_URL", value: $server}]}],
      resources: {limits: {cpuMillicores: 200, memoryBytes: 134217728}},
      snapshotConfig: {goldenSnapshotConfig: {mode: "GOLDEN_SNAPSHOT_MODE_DISABLED"}}
    }'
}

_probe_egress_policy() { # <audience>
  jq -n --arg host "$GATEWAY_HOST" --arg audience "$1" '{rules: [{http: {
      hostnames: [$host], ports: {numbers: [8080]},
      effects: {replaceHeaders: [{header: "Authorization", prefix: "Bearer ",
                                  actorJwt: {audiences: [$audience], expirationSeconds: 300}}]}
    }}]}'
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
  local name atespace="$2" audience="$3" dir lines="" deadline rc=1
  name="probe-$1-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
  dir="$(mktemp -d)"
  _probe_template "$name" "$atespace" >"$dir/template.json"
  _probe_egress_policy "$audience" >"$dir/egress.json"
  [[ "$atespace" == "$EX_NAMESPACE" ]] || _probe_atespace_exists || ex_ate create atespace "$atespace" >/dev/null
  if ex_ate create actor-template -f "$dir/template.json" >/dev/null \
     && ex_ate create actor "$name" -a "$atespace" --template "$name" >/dev/null \
     && ex_ate create egress-policy "$name" -a "$atespace" -f "$dir/egress.json" >/dev/null \
     && ex_ate resume actor "$name" -a "$atespace" >/dev/null; then
    deadline=$((SECONDS + 120))
    while (( SECONDS < deadline )); do
      lines="$(ex_ate logs actor "$name" -a "$atespace" --source containers 2>/dev/null \
        | jq -Rr 'fromjson? | .message // empty | select(startswith("PROBE "))' || true)"
      if grep -q '^PROBE done$' <<<"$lines"; then rc=0; break; fi
      sleep 2
    done
  fi
  rm -rf "$dir"
  probe_cleanup || rc=1
  (( rc == 0 )) || echo "    probe actor $atespace/$name failed: ${lines:-no output}" >&2
  printf '%s\n' "$lines"
  return "$rc"
}

probe_pod() {
  local rc=0
  kubectl -n "$EX_NAMESPACE" delete pod "$PROBE_POD" --ignore-not-found --wait=true >/dev/null
  # shellcheck disable=SC2016  # expanded in the pod
  jq -n --arg name "$PROBE_POD" --arg image "$CURL_IMAGE" --arg key "$EX_NAME_LABEL" --arg ex "$EX_NAME" \
    --arg gateway "$GATEWAY_URL" --arg server "$SERVER_URL" --arg script '
      for target in "gateway $GATEWAY_URL" "server $SERVER_URL"; do
        status="$(curl -s -m 10 -o /dev/null -w "%{http_code}" "${target#* }" -H "Content-Type: application/json" \
          -H "Accept: application/json, text/event-stream" -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\"}")"
        echo "PROBE ${target%% *} $status curl exit $?"
      done' '{
      apiVersion: "v1", kind: "Pod", metadata: {$name, labels: {($key): $ex}},
      spec: {restartPolicy: "Never", automountServiceAccountToken: false,
             securityContext: {runAsNonRoot: true, runAsUser: 100, seccompProfile: {type: "RuntimeDefault"}},
             containers: [{name: "probe", $image, command: ["sh", "-c", $script],
                           env: [{name: "GATEWAY_URL", value: $gateway}, {name: "SERVER_URL", value: $server}],
                           securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: ["ALL"]}}}]}
    }' | kubectl -n "$EX_NAMESPACE" apply -f - >/dev/null
  kubectl -n "$EX_NAMESPACE" wait pod "$PROBE_POD" --for=jsonpath='{.status.phase}'=Succeeded --timeout=120s >/dev/null || rc=1
  kubectl -n "$EX_NAMESPACE" logs "$PROBE_POD" || rc=1
  kubectl -n "$EX_NAMESPACE" delete pod "$PROBE_POD" --ignore-not-found --wait=true >/dev/null
  return "$rc"
}

probe_cleanup() {
  local atespace kind name objects
  # --grace-period=1: the probe's shell ignores SIGTERM.
  kubectl -n "$EX_NAMESPACE" delete pod "$PROBE_POD" --ignore-not-found --grace-period=1 >/dev/null || return 1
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
