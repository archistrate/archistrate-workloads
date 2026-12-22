"""Polaris objects of one example (examples/_lib/polaris.sh runs this in a pod in `polaris`).

Root credentials (pre-tenancy compromise, DESIGN §4.3 of 11-kafka-markets), the same
management API calls as the platform's polaris-config Job, scoped to one Iceberg
namespace:

  apply      the namespace, then per role: principal role, catalog role with its grants on
             the namespace only, the assignment, and its principals (named after the
             Keycloak `preferred_username`, service-account-<clientId>)
  delete     every table and view of the namespace, the namespace, the principals, catalog
             roles and principal roles. Tables are dropped without purge (the catalog
             doesn't enable it); polaris.sh removes their files as the RustFS root.
  leftovers  one line per object of the plan that still exists

Environment: POLARIS_URL, POLARIS_REALM, POLARIS_ROOT_CLIENT_ID, POLARIS_ROOT_CLIENT_SECRET,
EX_POLARIS_PLAN = {"catalog", "namespace", "roles": [{"name", "privileges", "principals"}]}.
"""
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request


class Error(Exception):
    def __init__(self, status, body):
        super().__init__(f"HTTP {status}: {body[:400]}")
        self.status = status


def q(name):
    return urllib.parse.quote(name, safe="")


class Polaris:
    def __init__(self):
        self.url = os.environ["POLARIS_URL"].rstrip("/")
        self.realm = os.environ.get("POLARIS_REALM", "POLARIS")
        self.token = None

    def send(self, method, path, body=None, form=None, auth=True):
        headers = {"Accept": "application/json", "Polaris-Realm": self.realm}
        data = None
        if form is not None:
            data = urllib.parse.urlencode(form).encode()
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        elif body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        if auth:
            headers["Authorization"] = f"Bearer {self.token}"
        req = urllib.request.Request(self.url + path, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                text = resp.read().decode()
        except urllib.error.HTTPError as e:
            raise Error(e.code, e.read().decode(errors="replace")) from None
        return json.loads(text) if text else {}

    def login(self):
        for attempt in range(10):
            try:
                self.token = self.send("POST", "/api/catalog/v1/oauth/tokens", auth=False, form={
                    "grant_type": "client_credentials", "scope": "PRINCIPAL_ROLE:ALL",
                    "client_id": os.environ["POLARIS_ROOT_CLIENT_ID"],
                    "client_secret": os.environ["POLARIS_ROOT_CLIENT_SECRET"]})["access_token"]
                return
            except (Error, urllib.error.URLError, OSError) as e:
                if attempt == 9:
                    raise
                print(f"polaris: login failed ({e}), retrying", file=sys.stderr)
                time.sleep(3)

    def get(self, path):
        try:
            return self.send("GET", path)
        except Error as e:
            if e.status == 404:
                return None
            raise

    def write(self, method, path, body=None, ok=()):
        """A write; False when it answers one of the `ok` statuses (409: exists, 404: gone)."""
        for attempt in range(1, 6):
            try:
                self.send(method, path, body)
                return True
            except Error as e:
                if e.status in ok and "Concurrency" not in str(e):
                    return False
                if attempt == 5 or "RetryOnConcurrencyException" not in str(e):
                    raise
                time.sleep(0.5 * attempt)


M = "/api/management/v1"


def grant(namespace, privilege):
    return {"type": "namespace", "namespace": [namespace], "privilege": privilege}


def grant_key(g):
    return json.dumps({k: g[k] for k in sorted(g)}, sort_keys=True)


def apply(api, plan):
    cat, ns = plan["catalog"], plan["namespace"]
    if api.write("POST", f"/api/catalog/v1/{q(cat)}/namespaces", {"namespace": [ns], "properties": {}}, ok=(409,)):
        print(f"namespace {cat}.{ns}: created")
    else:
        print(f"namespace {cat}.{ns}: exists")
    for role in plan["roles"]:
        name = role["name"]
        api.write("POST", f"{M}/principal-roles", {"principalRole": {"name": name}}, ok=(409,))
        api.write("POST", f"{M}/catalogs/{q(cat)}/catalog-roles", {"catalogRole": {"name": name}}, ok=(409,))
        base = f"{M}/catalogs/{q(cat)}/catalog-roles/{q(name)}/grants"
        have = {grant_key(g) for g in (api.get(base) or {}).get("grants", [])}
        for privilege in role["privileges"]:
            g = grant(ns, privilege)
            if grant_key(g) not in have:
                api.write("PUT", base, {"grant": g})
        api.write("PUT", f"{M}/principal-roles/{q(name)}/catalog-roles/{q(cat)}", {"catalogRole": {"name": name}})
        for principal in role["principals"]:
            # The returned credentials are discarded: the principal signs in with Keycloak tokens.
            api.write("POST", f"{M}/principals", {"principal": {"name": principal, "properties": {}},
                                                  "credentialRotationRequired": False}, ok=(409,))
            api.write("PUT", f"{M}/principals/{q(principal)}/principal-roles", {"principalRole": {"name": name}})
        print(f"role {name}: {len(role['privileges'])} privileges on {cat}.{ns}, "
              f"principals {', '.join(role['principals'])}")


def objects(api, plan):
    cat, ns = plan["catalog"], plan["namespace"]
    found = []
    if api.get(f"/api/catalog/v1/{q(cat)}/namespaces/{q(ns)}") is not None:
        found.append(("namespace", f"{cat}.{ns}"))
        for kind in ("tables", "views"):
            for ident in (api.get(f"/api/catalog/v1/{q(cat)}/namespaces/{q(ns)}/{kind}") or {}).get("identifiers", []):
                found.append((kind[:-1], f"{cat}.{ns}.{ident['name']}"))
    for role in plan["roles"]:
        for principal in role["principals"]:
            if api.get(f"{M}/principals/{q(principal)}") is not None:
                found.append(("principal", principal))
        if api.get(f"{M}/catalogs/{q(cat)}/catalog-roles/{q(role['name'])}") is not None:
            found.append(("catalog-role", f"{cat}/{role['name']}"))
        if api.get(f"{M}/principal-roles/{q(role['name'])}") is not None:
            found.append(("principal-role", role["name"]))
    return found


def delete(api, plan):
    cat, ns = plan["catalog"], plan["namespace"]
    base = f"/api/catalog/v1/{q(cat)}/namespaces/{q(ns)}"
    for kind, name in objects(api, plan):
        short = name.rsplit(".", 1)[-1]
        if kind in ("table", "view") and api.write("DELETE", f"{base}/{kind}s/{q(short)}", ok=(404,)):
            print(f"{kind} {name}: dropped")
    if api.write("DELETE", base, ok=(404,)):
        print(f"namespace {cat}.{ns}: dropped")
    for role in plan["roles"]:
        for principal in role["principals"]:
            if api.write("DELETE", f"{M}/principals/{q(principal)}", ok=(404,)):
                print(f"principal {principal}: deleted")
        if api.write("DELETE", f"{M}/catalogs/{q(cat)}/catalog-roles/{q(role['name'])}", ok=(404,)):
            print(f"catalog-role {cat}/{role['name']}: deleted")
        if api.write("DELETE", f"{M}/principal-roles/{q(role['name'])}", ok=(404,)):
            print(f"principal-role {role['name']}: deleted")


def main():
    action = sys.argv[1]
    plan = json.loads(os.environ["EX_POLARIS_PLAN"])
    api = Polaris()
    api.login()
    if action == "apply":
        apply(api, plan)
    elif action == "delete":
        delete(api, plan)
    elif action == "leftovers":
        for kind, name in objects(api, plan):
            print(f"polaris {kind} {name}")
    else:
        sys.exit(f"unknown action {action}")


if __name__ == "__main__":
    main()
