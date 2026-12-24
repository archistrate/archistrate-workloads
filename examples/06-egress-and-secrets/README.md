# 06-egress-and-secrets: one outside site, and a credential the agent never sees

An agent calls an API on the internet from its own sandbox. Besides its model, that is the only outside site it can reach.
It signs in with a token it doesn't have: it sends the word `placeholder`, and Substrate's egress gateway replaces it
with the real token on the way out. A confused or hijacked agent can't leak the token, because it never gets it.

**Proves** (platform
[IDENTITIES.md §7.4](https://github.com/archistrate/archistrate-platform/blob/main/infrastructure/IDENTITIES.md),
layer 2 and "Running scripts inside the agent"):

| Claim | Enforced by | `verify.sh` shows |
|---|---|---|
| The site gets the real token | [egress.yaml](manifests/egress.yaml) `authentication` | the site answers 200 with the token's user. The same request without the injection gets 401 |
| The sandbox never holds it | the gateway replaces the header outside the sandbox | a search of every process's environment and every file finds two planted decoys, and not the token. Neither do the logs |
| No other site answers | Substrate's default deny; [egress.yaml](manifests/egress.yaml) `origin` | another site, a subdomain, plain HTTP, IP addresses, the API server and an outside DNS server all fail, and all answer an ordinary pod |
| The name decides, not the address | the gateway looks up and dials the granted name itself | with the site's name and Google's address (8.8.8.8), the answer still comes from the site |
| Nobody else can use the token | the platform's grant for this atespace and this one Secret | another atespace, or a policy that names another Secret, gets 403 from the gateway |

```mermaid
flowchart LR
  user[user] -->|A2A| ctrl[kagent controller]
  ctrl --> actor
  subgraph ns [namespace and atespace ex-06-egress-and-secrets]
    actor[account-agent<br/>session actor, gVisor<br/>holds: placeholder]
    probe[probe actors<br/>verify.sh only]
    secret[(Secret<br/>dummyjson-token)]
  end
  actor -->|Bearer placeholder| egress[Substrate egress gateway<br/>allows the granted origin<br/>replaces the header]
  probe -->|Bearer placeholder| egress
  egress -->|asks for the token| cred[credential provider]
  cred -->|may read this Secret only| secret
  egress ==>|Bearer real token, TLS| site[dummyjson.com]
  egress -. refused .-x other[any other site,<br/>any IP address]
```

## Run

```bash
examples/06-egress-and-secrets/deploy.sh     # throwaway token + Application + throwaway user
examples/06-egress-and-secrets/verify.sh     # positive + negative checks (4 to 5 minutes)
examples/06-egress-and-secrets/teardown.sh   # sessions first, then everything else; zero leftovers
```

Needs, beyond the [examples prerequisites](../README.md#run-one): `kubectl-ate` (platform
`scripts/prereqs/install-kubectl-ate.sh`), `curl`, `yq`, and a cluster and workstation that can reach
`dummyjson.com`. The platform must own the namespace `ex-06-egress-and-secrets` as a kagent agent namespace, and let
Substrate read its Secret `dummyjson-token` (kagent README §3).

The token lasts 7 days. Run `deploy.sh` again to renew it; the gateway may use the old one for up to five more minutes.

## The site

[DummyJSON](https://dummyjson.com/docs/auth) is a public test API with invented users, whose passwords it publishes.
`deploy.sh` signs in as one of them and stores the token it gets. **Never put a real credential here**: it goes to a
site we don't run. This one opens nothing but an invented profile. It is still good evidence:

* **It checks the token.** Its signature is valid or it isn't, so a 200 proves that the real token arrived.
* **The token is new for each deployment** and in no manifest, prompt or model. Finding it in a sandbox would be a leak.
* **It names its user.** The agent isn't told the name, so the right answer needs the real token.
* **It doesn't echo it.** We found no path that returns the request's `Authorization` header (checked 2026-12-23).

The last point is a rule for any site you grant a credential to. kagent's `EgressPolicy` covers **every path** of an
origin. At httpbin.org or postman-echo.com, one call to `/headers` would hand the token to the sandbox, and nothing here
could stop it. The other sites we tried didn't fit: jigsaw.w3.org answers scripts with a browser check, and NASA's
`DEMO_KEY` allows 10 requests an hour.

## Why the checks look like this

* **The model proves nothing about enforcement.** It does what its instructions say. So most checks run in **probe
  actors** ([probe.sh](probe.sh)): raw Substrate actors on the same worker pool that try everything, with an egress policy
  compiled from the same [egress.yaml](manifests/egress.yaml). `verify.sh` then checks that kagent gave the Agent's own
  actors that same rule, and no other outside site but its model.
* **The search doesn't know what it is looking for.** Telling the sandbox the token would put it there. So
  [scan.sh](probe/scan.sh) looks for anything shaped like a token and prints only SHA-256 digests, which `verify.sh`
  compares outside. The decoys show that it can find one in the environment and in a file.
* **"Blocked" needs a control.** Something that is down looks blocked too. So an ordinary pod in the same namespace makes
  the same requests, and all of them must succeed. This also shows that the limit is the sandbox's, not the cluster's:
  ordinary pods here have internet access.
* **The last checks run in the Agent's own sandbox**, through the `bash` tool that kagent's runtime gives every model.
  The model can't make up the results, because it doesn't know the digests.

What this doesn't show: an agent may still **misuse** the site it was granted. It can send it anything it knows, and
do whatever the token allows. The gateway limits where a credential goes, not what is done with it there.

## Expected `verify.sh` output

```text
==> Positive checks
  ok   Application ex-06-egress-and-secrets is Synced/Healthy in project examples
  ok   the EgressPolicy and the Agent are tracked by ex-06-egress-and-secrets
  ok   Agent ex-06-egress-and-secrets/account-agent is Ready (golden snapshot taken)
  ok   kagent applied its EgressPolicy
    [ex-06-egress-and-secrets -> ex-06-egress-and-secrets/account-agent] TASK_STATE_COMPLETED
    You have the account of Avery Scott.
  ok   the agent names the user, which only the site can tell
==> The granted site, from a sandbox that sends a placeholder
  ok   the probe ran with this example's EgressPolicy
    placeholder: 200 {"id":126,"firstName":"Avery","lastName":"Scott",…
  ok   the site accepts the call: it got the real token
    no-header: 401 {"message":"Access Token is required"}
  ok   without the header nothing is added, and the site refuses (401)
  ok   the probe ran with the same grant, but no credential
    placeholder: 401 {"message":"Invalid/Expired Token!"}
  ok   then the site sees the placeholder and refuses it (401)
==> The token in the sandbox
    tokens found: 2, of which decoys: 2
  ok   environment and files hold two planted decoys, and not the token
  ok   the sandbox's logs don't contain it
  ok   nor do the logs of the egress gateway and the credential provider
==> Everything else, from the same sandbox
    other-site: 000 curl: (6) Could not resolve host: example.com
    subdomain: 000 curl: (6) Could not resolve host: cdn.dummyjson.com
    plain-http: 403 actor egress policy denied
    ip-https: 000 curl: (35) TLS connect error: … unexpected eof while reading
    ip-http: 403 actor egress policy denied
    other-site-ip: 000 curl: (35) TLS connect error: … unexpected eof while reading
    cluster-ip: 000 curl: (35) TLS connect error: … unexpected eof while reading
    dns: 000 no answer
  ok   no other site, subdomain, scheme, IP address or DNS server answers
    chosen-ip: 200 {"id":126,"firstName":"Avery","lastName":"Scott",…
  ok   an IP address chosen by the sandbox is ignored: the granted site answers
    host-header: 403 actor egress policy denied
  ok   another Host inside a connection to the site is refused
  ok   control: the probe pod ran, outside a sandbox
    other-site: 200 …
    subdomain: 302 Found. Redirecting to https://dummyjson.com/?ref=djcs
    plain-http: 301 …
    ip-https: 302 …
    ip-http: 301 …
    other-site-ip: 200 …
    cluster-ip: 200 …
    dns: 200 answered
  ok   control: from that pod, every one of them answers
==> Who may use the credential
  ok   the probe ran as an actor of atespace ex-06-egress-and-secrets-other
    no-header: 401 {"message":"Access Token is required"}
    placeholder: 403 actor egress policy denied
  ok   the same policy gives another atespace the site, but not the credential
  ok   the probe ran with a policy that names another Secret
    no-header: 401 {"message":"Access Token is required"}
    placeholder: 403 actor egress policy denied
  ok   no other Secret of this namespace can be sent out
==> The same in the Agent's own sandbox
    tokens found: 2, of which decoys: 2
  ok   its environment and files hold two planted decoys, and not the token
    [ex-06-egress-and-secrets -> ex-06-egress-and-secrets/account-agent] TASK_STATE_COMPLETED
    https://example.com blocked
    https://8.8.8.8 blocked
    http://1.1.1.1 blocked
  ok   example.com, 8.8.8.8 and 1.1.1.1 are blocked
  ok   none of the agent's answers contains the token
  ok   the user's sessions have actors
  ok   their compiled definitions don't contain the token
  ok   nor does the worker pod's log, with the logs of every sandbox so far
    outside the cluster: api.openai.com, dummyjson.com
  ok   their egress policy has the probe's rule, and no other outside site but the model
==> All checks passed.
```

(Shortened: long answers, and the platform scripts' sign-in lines. The model's own words vary.)

`tests/` has unit tests for the scanner and the checks; they need no cluster.

## kind ↔ EKS

Nothing here is kind-only except the worker image's mirror. On EKS, the Secret would come from AWS Secrets Manager through
an ExternalSecret, and tenant grants (platform Phase 1) replace the admin-applied prereqs. EKS nodes also have a metadata
address (169.254.169.254) worth adding to the blocked requests; on kind nothing answers there, so it would prove nothing.
