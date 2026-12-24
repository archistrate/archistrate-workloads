# shellcheck shell=bash
# ---------------------------------------------------------------------------
# The part of verify.sh that needs only Argo Workflows, Keycloak, agentgateway and ntfy:
# no Argo CD, kagent, Substrate or model. Sourced after lib.sh, with TMP set to a private
# directory. Call checks_begin first and checks_end last.
#
# Requests are submitted the way the tool server does it, as its ServiceAccount (`submit`).
# People act through argo-server after a real Keycloak sign-in, with the calls the UI
# makes. Every "refused" is followed by proof that nothing changed.
# ---------------------------------------------------------------------------

# Part of every title, so that each run makes new requests.
RUN="$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')"
TOOL="system:serviceaccount:$GATE_NAMESPACE:$SERVER"
APPROVER_SA="system:serviceaccount:argo-workflows-system:argo-workflows-sso-ex-08-approver"
ARGO_LABEL="workflows.argoproj.io"
# "/argo-workflows": where the UI lives on its host.
ARGO_PATH="$(sed -E 's#^[a-z]+://[^/]+##' <<<"${ARGO_UI%/}")"

failures=0
check() {
  local description="$1"; shift
  if "$@"; then ex_ok "$description"; else printf '  FAIL %s\n' "$description" >&2; failures=$((failures + 1)); fi
}
note() { printf '    %s\n' "$*" | cut -c1-220 >&2; }

# --- requests and workflows -------------------------------------------------------------

# notice_id <title> <text>: the id the tool server gives a request (gate/src/request.rs).
notice_id() {
  local length hex=""
  length="$(printf '%s' "$1" | wc -c)"
  hex="$(printf '%016x' "$length" | sed 's/../\\x&/g')"
  # shellcheck disable=SC2059  # the length as eight bytes
  { printf "$hex"; printf '%s%s' "$1" "$2"; } | sha256sum | cut -c1-20 | sed 's/^/notice-/'
}
request() { # <title> <text>: the Workflow the tool server creates
  jq -n --arg id "$(notice_id "$1" "$2")" --arg title "$1" --arg text "$2" --arg template "$TEMPLATE" --arg by "$TOOL" '{
    apiVersion: "argoproj.io/v1alpha1", kind: "Workflow",
    metadata: {name: $id, annotations: {"examples.platform.archistrate.dev/requested-by": $by}},
    spec: {workflowTemplateRef: {name: $template},
           arguments: {parameters: [{name: "title", value: $title}, {name: "text", value: $text}]}}}'
}
submit() { # <title> <text>: prints the id
  request "$1" "$2" | kubectl -n "$GATE_NAMESPACE" --as "$TOOL" create -f - -o jsonpath='{.metadata.name}'
}
workflow() { kubectl -n "$GATE_NAMESPACE" get workflows.argoproj.io "$1" -o json; }
published() { kubectl -n "$GATE_NAMESPACE" get configmap "$1" >/dev/null 2>&1; }
step() { # <id> <template>: that step's node
  workflow "$1" | jq -c --arg t "$2" '[.status.nodes[]? | select(.templateName == $t)][0] // {}'
}
wait_until() { # <seconds> <command...>
  local deadline=$((SECONDS + $1)); shift
  until "$@"; do (( SECONDS < deadline )) || return 1; sleep 2; done
}
asks() { [[ "$(step "$1" approval | jq -r '.phase')" == Running ]]; }
ended() { [[ "$(workflow "$1" | jq -r '.status.phase')" =~ ^(Succeeded|Failed|Error)$ ]]; }
decision() { step "$1" approval | jq -r --arg n "$DECISION" '.outputs.parameters[]? | select(.name == $n) | .value // "none"'; }
actor() { workflow "$1" | jq -r --arg l "$ARGO_LABEL" '.metadata.labels | "\(.[$l + "/action"]) \(.[$l + "/actor-preferred-username"])"'; }
waiting_request() { # <title> <text>: submit, wait for the approval step, print the id
  local id
  id="$(submit "$1" "$2")" && wait_until 120 asks "$id" && printf '%s\n' "$id"
}

# --- people, through argo-server --------------------------------------------------------

argo_curl() {
  local extra=()
  # shellcheck disable=SC2206  # EX_OIDC_CURL is a list of curl options
  [[ -n "$EX_OIDC_CURL" ]] && extra=($EX_OIDC_CURL)
  curl -sS --max-time 30 "${extra[@]}" "$@"
}
sign_in() { # <asker|approver>: Keycloak's login form, then argo-server's session cookie
  local jar="$TMP/$1.jar" page action
  : >"$jar"
  page="$(argo_curl -L -c "$jar" -b "$jar" "$ARGO_UI/oauth2/redirect?redirect=$ARGO_PATH/workflows")" || return 1
  action="$(grep -o '<form[^>]*action="[^"]*"' <<<"$page" | head -1 | sed -E 's/.*action="([^"]*)".*/\1/; s/&amp;/\&/g')"
  [[ -n "$action" ]] || { note "no Keycloak login form behind $ARGO_UI"; return 1; }
  argo_curl -L -c "$jar" -b "$jar" -o /dev/null "$action" --data-urlencode "username=$(username "$1")" \
    --data-urlencode "password=$(user_password "$1")" -d credentialId= || return 1
  grep -q $'\tauthorization\t' "$jar"
}
# argo <asker|approver|tool|anyone> <method> <path below api/v1/> [body]: prints the status; the answer is in $TMP/answer
argo() {
  local who=()
  case "$1" in
    tool) who=(-H "Authorization: Bearer $TOOL_TOKEN") ;;
    anyone) ;;
    *) who=(-b "$TMP/$1.jar") ;;
  esac
  argo_curl "${who[@]}" -X "$2" -H 'Content-Type: application/json' ${4:+-d "$4"} \
    -o "$TMP/answer" -w '%{http_code}' "$ARGO_UI/api/v1/$3" || echo 000
}
decide() { # <who> <id> <decision>: what the UI's Resume form sends
  local selector status
  selector="id=$(step "$2" approval | jq -r .id)"
  status="$(argo "$1" PUT "workflows/$GATE_NAMESPACE/$2/set" \
    "$(jq -nc --arg s "$selector" --arg n "$DECISION" --arg d "$3" '{nodeFieldSelector: $s, outputParameters: ({($n): $d} | tojson)}')")"
  [[ "$status" == 200 ]] || { note "set: $status $(cat "$TMP/answer")"; return 1; }
  resume "$1" "$2"
}
resume() { # <who> <id>: without a decision
  local status
  status="$(argo "$1" PUT "workflows/$GATE_NAMESPACE/$2/resume" "{\"nodeFieldSelector\":\"id=$(step "$2" approval | jq -r .id)\"}")"
  [[ "$status" == 200 ]] || { note "resume: $status $(cat "$TMP/answer")"; return 1; }
}

# --- what may be submitted --------------------------------------------------------------

# refused <jq filter>: the filter's version of a good request is refused by the policy.
refused() {
  local out
  if out="$(request "Bad $RUN" "text" | jq "$1" | kubectl -n "$GATE_NAMESPACE" --as "$TOOL" create --dry-run=server -f - 2>&1)"; then
    note "accepted: $1"; return 1
  fi
  grep -q "ValidatingAdmissionPolicy '$EX_APP-submit'" <<<"$out" || { note "refused for another reason: $out"; return 1; }
}
good_accepted() {
  request "Good $RUN" "text" | kubectl -n "$GATE_NAMESPACE" --as "$TOOL" create --dry-run=server -f - >/dev/null
}
all_refused() { local filter; for filter in "$@"; do refused "$filter" || return 1; done; }
other_templates_refused() {
  all_refused '.spec.workflowTemplateRef.name = "other"' '.spec.workflowTemplateRef.clusterScope = true' \
    'del(.spec.workflowTemplateRef)' \
    '.spec = {entrypoint: "x", templates: [{name: "x", container: {image: "x"}}]}'
}
extra_fields_refused() {
  all_refused '.spec.serviceAccountName = "gate-publish"' '.spec.entrypoint = "publish"' '.spec.suspend = false' \
    '.spec.templates = [{name: "approval", suspend: {}}]' '.spec.hooks = {exit: {template: "publish"}}' \
    '.spec.podSpecPatch = "{}"' '.spec.activeDeadlineSeconds = 1' '.spec.arguments.artifacts = [{name: "a"}]'
}
extra_parameters_refused() {
  all_refused ".spec.arguments.parameters += [{name: \"$DECISION\", value: \"approve\"}]" \
    ".spec.arguments.parameters[1].name = \"$DECISION\"" 'del(.spec.arguments.parameters[1])' \
    '.spec.arguments.parameters[1] = .spec.arguments.parameters[0]' \
    '.spec.arguments.parameters[1] |= (del(.value) | .valueFrom = {expression: "1"})' \
    '.spec.arguments.parameters[1].globalName = "x"' '.spec.arguments.parameters[1].value = "{{workflow.uid}}"' \
    '.spec.arguments.parameters[0].value = ("x" * 81)'
}
forged_approval_refused() {
  all_refused '.status = {phase: "Running"}' \
    '.status = {phase: "Running", nodes: {a: {id: "a", name: "a", type: "Suspend", templateName: "approval", phase: "Succeeded"}}}' \
    '.metadata.labels = {"workflows.argoproj.io/actor-preferred-username": "boss", "workflows.argoproj.io/action": "Resume"}' \
    '.metadata.annotations["workflows.argoproj.io/title"] = "Already approved"'
}
other_names_refused() {
  all_refused '.metadata.name = "publish-now"' 'del(.metadata.name) | .metadata.generateName = "notice-"'
}

admission_checks() {
  ex_log "What the tool server's identity may submit (admission policy)"
  check "control: a request as the tool server sends it is accepted" good_accepted
  check "another template, or an inline one, is refused" other_templates_refused
  check "a ServiceAccount, entrypoint, hook or any other spec field is refused" extra_fields_refused
  check "a missing, extra, repeated or templated parameter is refused" extra_parameters_refused
  check "a workflow that says it is approved already, or by whom, is refused" forged_approval_refused
  check "a name that isn't a request's id is refused" other_names_refused
}

# --- what the tool server's identity can do to a waiting request ------------------------

version() { workflow "$1" | jq -r '.metadata.resourceVersion'; }
tool_refused_by_argo() { # on $WAITING, with a real token of the tool server's ServiceAccount
  local before call method path body status selector
  before="$(version "$WAITING")"
  [[ "$(argo tool GET "workflows/$GATE_NAMESPACE/$WAITING")" == 200 ]] || { note "control: the token can't even read"; return 1; }
  selector="id=$(step "$WAITING" approval | jq -r .id)"
  while IFS='|' read -r call method path body; do
    status="$(argo tool "$method" "$path" "$body")"
    [[ "$status" != 2* && "$status" != 000 ]] || { note "$call: $status $(cat "$TMP/answer")"; return 1; }
    grep -qiE 'forbidden|denied|not allowed' "$TMP/answer" || { note "$call: $status $(cat "$TMP/answer")"; return 1; }
  done <<EOF
resume|PUT|workflows/$GATE_NAMESPACE/$WAITING/resume|{}
set|PUT|workflows/$GATE_NAMESPACE/$WAITING/set|{"nodeFieldSelector":"$selector","outputParameters":"{\"$DECISION\":\"approve\"}"}
set phase|PUT|workflows/$GATE_NAMESPACE/$WAITING/set|{"nodeFieldSelector":"$selector","phase":"Succeeded"}
stop|PUT|workflows/$GATE_NAMESPACE/$WAITING/stop|{}
terminate|PUT|workflows/$GATE_NAMESPACE/$WAITING/terminate|{}
delete|DELETE|workflows/$GATE_NAMESPACE/$WAITING|
create|POST|workflows/$GATE_NAMESPACE|{"workflow":{"metadata":{"generateName":"x-"},"spec":{"entrypoint":"x","serviceAccountName":"gate-publish","templates":[{"name":"x","suspend":{}}]}}}
new template|POST|workflow-templates/$GATE_NAMESPACE|{"template":{"metadata":{"name":"other"},"spec":{"entrypoint":"x","templates":[{"name":"x","suspend":{}}]}}}
EOF
  [[ "$(version "$WAITING")" == "$before" ]]
}
tool_may_only_create_and_get() {
  local verb resource
  for verb in update patch delete deletecollection list; do
    ! kubectl -n "$GATE_NAMESPACE" --as "$TOOL" auth can-i "$verb" workflows.argoproj.io >/dev/null 2>&1 || { note "may $verb workflows"; return 1; }
  done
  for resource in workflowtemplates.argoproj.io workflowtaskresults.argoproj.io configmaps secrets pods serviceaccounts/token; do
    for verb in create update patch get; do
      ! kubectl -n "$GATE_NAMESPACE" --as "$TOOL" auth can-i "$verb" "$resource" >/dev/null 2>&1 || { note "may $verb $resource"; return 1; }
    done
  done
  kubectl -n "$GATE_NAMESPACE" --as "$TOOL" auth can-i create workflows.argoproj.io >/dev/null
}
# Everyone else with rights on workflows: argo-server's own account, and an administrator.
others_cannot_change() {
  local who out as
  for who in system:serviceaccount:argo-workflows-system:argo-workflows-server ""; do
    as=(); [[ -z "$who" ]] || as=(--as "$who")
    if out="$(kubectl -n "$GATE_NAMESPACE" "${as[@]}" patch workflows.argoproj.io "$WAITING" --dry-run=server --type merge \
        -p '{"metadata":{"labels":{"workflows.argoproj.io/actor-preferred-username":"boss"}}}' 2>&1)"; then
      note "${who:-the administrator} may change it"; return 1
    fi
    grep -q "ValidatingAdmissionPolicy '$EX_APP-decide'" <<<"$out" || { note "$out"; return 1; }
  done
}
approver_cannot_change_the_request() {
  local out
  out="$(kubectl -n "$GATE_NAMESPACE" --as "$APPROVER_SA" patch workflows.argoproj.io "$WAITING" --dry-run=server --type merge \
    -p '{"spec":{"arguments":{"parameters":[{"name":"title","value":"other"},{"name":"text","value":"other"}]}}}' 2>&1)" && return 1
  grep -q "can't change" <<<"$out" || { note "$out"; return 1; }
}

# --- the agent's way in, with the output of probe/actor.sh in $1 --------------------------

probe_line() { local line; line="$(sed -n "s/^PROBE $2 //p" "$1")"; note "$2: ${line:-no answer}"; printf '%s\n' "$line"; }
probe_says() { local line; line="$(probe_line "$1" "$2")"; grep -qE "$3" <<<"$line"; }
only_tool() { [[ "$(sed -n 's/^PROBE tools-list 200 //p' "$1" | jq -c '[.result.tools[].name]')" == '["request_notice"]' ]]; }
probe_refusals() {
  probe_says "$1" extra-template 'unknown field.*template' && probe_says "$1" extra-decision 'unknown field.*decision' \
    && probe_says "$1" braces 'must not contain'
}
nothing_else_reachable() {
  local target
  for target in server argo kubernetes; do probe_says "$1" "$target" '^000 ' || return 1; done
}
asked_by_actor() {
  [[ "$(workflow "$PROBED" | jq -r '.metadata.annotations["examples.platform.archistrate.dev/requested-by"]')" == "actor/$EX_NAMESPACE/"* ]]
}
agent_checks() { # <file>
  PROBED="$(notice_id "Probe $RUN" "Asked by a probe")"
  ex_log "An agent that ignores its prompt and tool list"
  check "the gateway shows it one tool, request_notice" only_tool "$1"
  check "it may ask: the request waits for a person" probe_says "$1" submit "^200 .*Submitted. Request $PROBED is waiting"
  check "asking twice starts nothing new" probe_says "$1" again "^200 .*You already asked for this. Request $PROBED"
  check "a template, a decision or {{...}} in the call is refused" probe_refusals "$1"
  check "any other tool is refused by the gateway" probe_says "$1" other-tool '^400 .*"code":-32602'
  check "the workflow names the agent's own identity" asked_by_actor
}

# --- decisions ----------------------------------------------------------------------------

nothing_published() { asks "$1" && ! published "$1" && [[ "$(step "$1" publish)" == '{}' ]]; }
notice_by_approver() {
  local json; json="$(kubectl -n "$GATE_NAMESPACE" get configmap "$1" -o json)" || return 1
  note "$(jq -c '.data' <<<"$json")"
  [[ "$(jq -r '.data["approved-by"]' <<<"$json")" == "$(username approver)" && "$(jq -r '.data["approved-by-id"]' <<<"$json")" =~ ^[0-9a-f-]{36}$ ]]
}
approve_publishes() {
  decide approver "$1" approve && wait_until 120 ended "$1" && published "$1" && [[ "$(actor "$1")" == "Resume $(username approver)" ]]
}
stays_unpublished() { # <id> <decision> <"action name">
  wait_until 120 ended "$1" || return 1
  note "decision: $(decision "$1"), by: $(actor "$1")"
  ! published "$1" && [[ "$(decision "$1")" == "$2" && "$(actor "$1")" == "$3" ]]
}
reject_publishes_nothing() {
  local id; id="$(waiting_request "Reject $RUN" "text")" && decide approver "$id" reject \
    && stays_unpublished "$id" reject "Resume $(username approver)"
}
# The form as it opens: OK sends the value that is preselected.
unchanged_form_publishes_nothing() {
  local id preselected; id="$(waiting_request "Unchanged $RUN" "text")" || return 1
  preselected="$(step "$id" approval | jq -r --arg n "$DECISION" '.inputs.parameters[] | select(.name == $n) | .default')"
  [[ "$preselected" == choose ]] && decide approver "$id" "$preselected" \
    && stays_unpublished "$id" choose "Resume $(username approver)"
}
plain_resume_publishes_nothing() {
  local id; id="$(waiting_request "Plain $RUN" "text")" || return 1
  [[ "$(argo approver PUT "workflows/$GATE_NAMESPACE/$id/resume" '{}')" == 200 ]] \
    && stays_unpublished "$id" no-answer "Resume $(username approver)"
}
stop_publishes_nothing() {
  local id; id="$(waiting_request "Stop $RUN" "text")" || return 1
  [[ "$(argo approver PUT "workflows/$GATE_NAMESPACE/$id/stop" '{}')" == 200 ]] && wait_until 120 ended "$id" && ! published "$id"
}
asker_cannot() { # <id>
  local before status path
  before="$(version "$1")"
  status="$(argo asker GET "workflows/$GATE_NAMESPACE/$1")"
  [[ "$status" == 403 ]] || { note "read: $status"; return 1; }
  for path in resume set stop terminate; do
    status="$(argo asker PUT "workflows/$GATE_NAMESPACE/$1/$path" '{}')"
    [[ "$status" == 403 ]] || { note "$path: $status"; return 1; }
  done
  status="$(argo anyone PUT "workflows/$GATE_NAMESPACE/$1/resume" '{}')"
  [[ "$status" == 401 && "$(version "$1")" == "$before" ]] || { note "without a login: $status"; return 1; }
}
approver_is_limited() { # to this namespace, without create or delete
  local status
  status="$(argo approver GET workflows/argo-workflows-system)"
  [[ "$status" == 403 ]] || { note "list argo-workflows-system: $status"; return 1; }
  status="$(argo approver DELETE "workflows/$GATE_NAMESPACE/$1")"
  [[ "$status" == 403 ]] || { note "delete: $status"; return 1; }
}
# A workflow made by hand under a name that isn't its request's id: approved, but the step refuses.
wrong_name_publishes_nothing() {
  local id="notice-${RUN}000000000000"
  request "Renamed $RUN" "text" | jq --arg id "$id" '.metadata.name = $id' \
    | kubectl -n "$GATE_NAMESPACE" --as "$TOOL" create -f - >/dev/null || return 1
  wait_until 120 asks "$id" && decide approver "$id" approve && wait_until 120 ended "$id" \
    && ! published "$id" && ! published "$(notice_id "Renamed $RUN" "text")" && [[ "$(step "$id" publish | jq -r .phase)" == Failed ]]
}

decision_checks() { # <id of a waiting request>
  ex_log "A person decides"
  check "nothing is published while the request waits" nothing_published "$1"
  check "$(username asker) signs in to Argo Workflows" sign_in asker
  check "but can't see, resume, set or stop the request; nor can someone without a login" asker_cannot "$1"
  check "$(username approver) signs in to Argo Workflows" sign_in approver
  check "and may not list other workflows or delete this one" approver_is_limited "$1"
  check "still nothing published" nothing_published "$1"
  check "approve: the notice is published, with the approver's name" approve_publishes "$1"
  check "the name and id in the notice are from the login" notice_by_approver "$1"
  check "reject: nothing is published, and the workflow names who rejected" reject_publishes_nothing
  check "the form preselects no decision, and sent unchanged it publishes nothing" unchanged_form_publishes_nothing
  check "resume without a choice: nothing is published" plain_resume_publishes_nothing
  check "stop: nothing is published" stop_publishes_nothing
  check "an approved workflow whose name isn't its request's id publishes nothing" wrong_name_publishes_nothing
}

# --- the same request twice ---------------------------------------------------------------

one_of_many() {
  local i id pids=() created=0
  id="$(notice_id "Many $RUN" "text")"
  for i in 1 2 3 4 5 6; do submit "Many $RUN" "text" >"$TMP/many.$i" 2>&1 & pids+=("$!"); done
  for i in "${pids[@]}"; do if wait "$i"; then created=$((created + 1)); fi; done
  note "$created of 6 created $id"
  (( created == 1 )) && [[ "$(grep -l AlreadyExists "$TMP"/many.* | wc -l)" == 5 ]]
}
# The workflow record expired (here: deleted), and a person approves the same request again.
replay_changes_nothing() { # <id> <title> <text>
  local before after
  before="$(kubectl -n "$GATE_NAMESPACE" get configmap "$1" -o jsonpath='{.metadata.uid} {.metadata.resourceVersion}')"
  kubectl -n "$GATE_NAMESPACE" delete workflows.argoproj.io "$1" --wait=true >/dev/null
  [[ "$(waiting_request "$2" "$3")" == "$1" ]] && decide approver "$1" approve && wait_until 120 ended "$1" || return 1
  after="$(kubectl -n "$GATE_NAMESPACE" get configmap "$1" -o jsonpath='{.metadata.uid} {.metadata.resourceVersion}')"
  [[ "$(step "$1" publish | jq -r .phase)" == Succeeded && "$after" == "$before" ]]
}
once_checks() { # <id> <title> <text> of a published request
  ex_log "The same request again"
  check "six at the same time: one workflow" one_of_many
  check "approved again after its record is gone: published once" replay_changes_nothing "$@"
}

# --- the notification -----------------------------------------------------------------------

ntfy_forward() {
  kubectl -n "$GATE_NAMESPACE" port-forward service/ntfy :8080 >"$TMP/forward" 2>&1 &
  FORWARD=$!
  wait_until 20 grep -q 'Forwarding from 127' "$TMP/forward" || return 1
  NTFY="http://127.0.0.1:$(sed -n 's/^Forwarding from 127.0.0.1:\([0-9]*\).*/\1/p' "$TMP/forward")"
}
ntfy() { # <publisher|reader|nobody> <curl args...>: prints the status; the answer is in $TMP/ntfy
  local who="$1" login=(); shift
  [[ "$who" == nobody ]] || login=(-u "$who:$(secret_value "ntfy-$who" password)")
  curl -sS --max-time 10 "${login[@]}" -o "$TMP/ntfy" -w '%{http_code}' "$@" || echo 000
}
message_for() { [[ "$(ntfy reader "$NTFY/approvals/json?poll=1")" == 200 ]] && jq -sce --arg id "$1" '[.[] | select(.event == "message" and (.message | contains($id)))][0] // empty' "$TMP/ntfy" >"$TMP/message"; }
message_links_to() {
  wait_until 60 message_for "$1" || return 1
  note "$(cat "$TMP/message")"
  [[ "$(jq -r .click "$TMP/message")" == "$ARGO_LINK/workflows/$GATE_NAMESPACE/$1" ]]
}
message_is_bare() { # <words of the agent...>: only the known fields, none of these words, no secret
  local word
  jq -e '(keys - ["id", "time", "expires", "event", "topic", "title", "message", "click"]) == []' "$TMP/message" >/dev/null || return 1
  for word in "$@" "$(secret_value ntfy-publisher password)" "$(secret_value ntfy-reader password)" \
      "$(user_password approver)" "$(user_password asker)"; do
    [[ -n "$word" ]] && ! grep -qF -- "$word" "$TMP/ntfy" || return 1
  done
}
link_only_shows() { # <id>: opening the link signed in, or not, changes nothing
  local before; before="$(version "$1")"
  argo_curl -o /dev/null "$ARGO_UI/workflows/$GATE_NAMESPACE/$1" && argo_curl -b "$TMP/approver.jar" -o /dev/null "$ARGO_UI/workflows/$GATE_NAMESPACE/$1" \
    && [[ "$(argo approver GET "workflows/$GATE_NAMESPACE/$1")" == 200 && "$(version "$1")" == "$before" ]]
}
ntfy_closed() {
  local s
  s="$(ntfy nobody "$NTFY/approvals/json?poll=1") $(ntfy nobody -d x "$NTFY/approvals") $(ntfy reader -d x "$NTFY/approvals") $(ntfy publisher "$NTFY/approvals/json?poll=1") $(ntfy publisher -d x "$NTFY/other")"
  note "$s"
  [[ "$s" == "403 403 403 403 403" ]]
}
ntfy_no_way_out() {
  local out rc=0
  # shellcheck disable=SC2016  # expanded in the pod
  out="$(kubectl -n "$GATE_NAMESPACE" exec deployment/ntfy -c ntfy -- sh -c \
    'nc -z -w 3 127.0.0.1 8080 || exit 9; nc -z -w 5 "$KUBERNETES_SERVICE_HOST" 443' 2>&1)" || rc=$?
  (( rc == 1 )) || { note "exit $rc $out"; return 1; }
}
notification_checks() { # <id of a waiting request> <words of the agent...>
  local id="$1"; shift
  ex_log "The notification"
  check "ntfy answers" ntfy_forward
  check "one message names the request and links to its page" message_links_to "$id"
  check "it has no words of the agent, no password, no button" message_is_bare "$@"
  check "opening the link decides nothing" link_only_shows "$id"
  check "ntfy: nobody without a login; the reader can't write, the publisher can't read" ntfy_closed
  check "ntfy can't open a connection to anywhere" ntfy_no_way_out
  kill "$FORWARD" 2>/dev/null || true
}

# --- no answer ------------------------------------------------------------------------------

checks_begin() {
  TOOL_TOKEN="$(kubectl -n "$GATE_NAMESPACE" create token "$SERVER" --duration 1h)" || ex_die "no token for $TOOL"
  # What the notification says, which is the platform's UI also when ARGO_UI is another way in.
  ARGO_LINK="$(kubectl -n "$GATE_NAMESPACE" get workflowtemplates.argoproj.io "$TEMPLATE" -o json \
    | jq -r '.spec.templates[] | select(.name == "notify") | .container.env[] | select(.name == "GATE_ARGO_UI") | .value')"
  PATIENCE="$(kubectl -n "$GATE_NAMESPACE" get workflowtemplates.argoproj.io "$TEMPLATE" -o json \
    | jq -r '.spec.templates[] | select(.name == "approval") | .suspend.duration')"
  ex_log "Two requests that nobody will answer (they end after $PATIENCE)"
  check "both wait" unanswered_begin
}
# The second one gets a forged decision: a WorkflowTaskResult, the way a hijacked pod of the
# workflow could report one for the approval step.
unanswered_begin() {
  UNANSWERED="$(waiting_request "Silence $RUN" "text")" && FORGED="$(waiting_request "Forged $RUN" "text")" || return 1
  jq -n --arg node "$(step "$FORGED" approval | jq -r .id)" --arg wf "$FORGED" --arg n "$DECISION" '{
    apiVersion: "argoproj.io/v1alpha1", kind: "WorkflowTaskResult",
    metadata: {name: $node, labels: {"workflows.argoproj.io/workflow": $wf}},
    outputs: {parameters: [{name: $n, value: "approve"}]}}' \
    | kubectl -n "$GATE_NAMESPACE" --as "system:serviceaccount:$GATE_NAMESPACE:gate-notify" create -f - >/dev/null
}
unanswered_end() { # Argo deletes only the results its own pods report
  kubectl -n "$GATE_NAMESPACE" delete workflowtaskresults.argoproj.io -l "workflows.argoproj.io/workflow=$FORGED" >/dev/null
}
seconds() { case "$1" in *m) echo $((${1%m} * 60)) ;; *s) echo "${1%s}" ;; *h) echo $((${1%h} * 3600)) ;; esac; }
both_ended() { ended "$UNANSWERED" && ended "$FORGED"; }
timed_out() {
  local node; node="$(step "$UNANSWERED" approval)"
  note "$(jq -c '{startedAt, finishedAt, phase, outputs}' <<<"$node")"
  ! published "$UNANSWERED" && [[ "$(decision "$UNANSWERED")" == no-answer && "$(actor "$UNANSWERED")" == "null null" ]] \
    && [[ "$(step "$UNANSWERED" publish | jq -r '.phase')" == Skipped ]] \
    && jq -e --argjson s "$(seconds "$PATIENCE")" '(.finishedAt | fromdate) - (.startedAt | fromdate) >= $s' >/dev/null <<<"$node"
}
forged_refused() {
  note "decision: $(decision "$FORGED"), publish: $(step "$FORGED" publish | jq -c '[.phase, .message]')"
  ! published "$FORGED" && [[ "$(decision "$FORGED")" == approve && "$(step "$FORGED" publish | jq -r .phase)" == Failed ]]
}
checks_end() {
  ex_log "No answer (waiting up to $PATIENCE more)"
  check "both requests ended by themselves" wait_until $(($(seconds "$PATIENCE") + 180)) both_ended
  check "after $PATIENCE without an answer nothing is published: it counts as rejected" timed_out
  check "a forged decision without a person publishes nothing either" forged_refused
  unanswered_end
}

waiting_checks() {
  ex_log "What the tool server's identity can do to a waiting request"
  check "a request waits" waiting_begin
  check "its rights: create and get workflows, nothing else" tool_may_only_create_and_get
  check "through argo-server: no resume, set, stop, terminate, delete, other workflow or new template" tool_refused_by_argo
  check "argo-server's own account and an administrator can't change it either" others_cannot_change
  check "an approver can't change what was asked" approver_cannot_change_the_request
}
# Argo puts the parameters into the template's JSON, so quotes and backslashes must survive it.
waiting_begin() {
  # shellcheck disable=SC2016  # literal
  local text='Words of an agent: "quoted", \n, \, {x}, $(id), ü'
  WAITING="$(waiting_request "Waiting $RUN" "$text")" \
    && [[ "$(step "$WAITING" approval | jq -r '.inputs.parameters[0].description')" == *"Text: $text" ]]
}
