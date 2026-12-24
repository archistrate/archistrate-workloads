"""A stand-in for Keycloak's login form and device flow (RFC 8628), for oidc_test.sh.

Prints its port. The sign-in needs both forms in order: login (user alice, password
right), then consent. The client id picks the behavior: `pending` answers
authorization_pending and slow_down before the token, `denied` refuses the grant,
`off` has no device flow.
"""
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse
import json

state = {"approved": False, "polls": 0}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def answer(self, code, body, headers=()):
        data = (body if isinstance(body, str) else json.dumps(body)).encode()
        self.send_response(code)
        for name, value in headers:
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        path = urlparse(self.path).path
        if path in ("/device", "/oauth2/start"):
            self.answer(200, f'<form id="login" action="{base}/login?a=1&amp;b=2" method="post">')
        elif path == "/consent" and "signed-in=yes" in self.headers.get("Cookie", ""):
            self.answer(200, '<form class="x" action="/realms/test/consent" method="POST">'
                             '<input type="hidden" name="code" value="c-1"><input name="accept" type="submit">')
        else:
            self.answer(404, "")

    def do_POST(self):
        url = urlparse(self.path)
        form = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
        value = lambda name: form.get(name, [""])[0]
        if url.path.endswith("/auth/device"):
            if value("client_id") == "off":
                return self.answer(400, {"error": "unauthorized_client"})
            state.update(approved=False, polls=0)
            assert "microprofile-jwt" in value("scope")
            return self.answer(200, {"device_code": "d-1", "user_code": "U-1", "interval": 0, "expires_in": 30,
                                     "verification_uri_complete": f"{base}/device?user_code=U-1"})
        if url.path == "/login":
            if (url.query, value("username"), value("password")) == ("a=1&b=2", "alice", "right & proper"):
                return self.answer(302, "", [("Location", "/consent"), ("Set-Cookie", "signed-in=yes")])
            return self.answer(200, '<form action="/login">Invalid username or password.')
        if url.path == "/realms/test/consent":
            state["approved"] = (value("code"), value("accept")) == ("c-1", "Yes")
            return self.answer(200, "")
        if url.path.endswith("/token"):
            state["polls"] += 1
            if value("client_id") == "denied":
                return self.answer(400, {"error": "access_denied"})
            if value("client_id") == "pending" and state["polls"] < 3:
                return self.answer(400, {"error": ["authorization_pending", "slow_down"][state["polls"] - 1]})
            if state["approved"] and value("device_code") == "d-1":
                return self.answer(200, {"access_token": "the-token"})
            return self.answer(400, {"error": "authorization_pending"})
        self.answer(404, "")


server = HTTPServer(("127.0.0.1", 0), Handler)
base = f"http://127.0.0.1:{server.server_port}"
print(server.server_port, flush=True)
server.serve_forever()
