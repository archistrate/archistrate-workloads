"""A stand-in for Agent Registry v0.4.0's /v0/apply and GET /v0/<kind>s/<name>.

Statuses, bodies and error texts are the real server's: /v0/apply always answers
200 and reports each entry in .results. FAKE_FAIL names an entry it can't store
or delete. Prints its port, then serves until killed.
"""

import http.server
import json
import os
import re

STORE = set()
FAIL = os.environ.get("FAKE_FAIL", "")


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def answer(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def batch(self, act):
        body = self.rfile.read(int(self.headers["Content-Length"])).decode()
        if self.headers["Authorization"] != "Bearer publisher":
            return self.answer(403, {"title": "Forbidden"})
        results = []
        for document in re.split(r"^---$", body, flags=re.M):
            kind = re.search(r"^kind: (\S+)", document, re.M)[1]
            name = re.search(r"^  name: (\S+)", document, re.M)[1]
            results.append({"kind": kind, "name": name, **act(f"/v0/{kind.lower()}s/{name}", name)})
        return self.answer(200, {"results": results})

    def do_POST(self):
        def apply(path, name):
            if name == FAIL:
                return {"status": "failed", "error": "validation: spec: invalid resource reference"}
            STORE.add(path)
            return {"status": "created"}

        self.batch(apply)

    def do_DELETE(self):
        def delete(path, name):
            if name == FAIL:
                return {"status": "failed", "error": "delete: database is closed"}
            if path not in STORE:
                return {"status": "failed", "error": f"not found: default/{name}"}
            STORE.remove(path)
            return {"status": "deleted"}

        self.batch(delete)

    def do_GET(self):
        self.answer(200 if self.path in STORE else 404, {})


server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
print(server.server_port, flush=True)
server.serve_forever()
