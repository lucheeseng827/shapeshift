"""The lab's stand-in for a shop's APIs: a paged REST endpoint and a SOAP service over one
in-memory table of orders, so track 02 can pull from both and watch new orders arrive.

    GET  /v1/orders?updated_since=&size=    Bearer token; JSON {"data": {"items": [...]},
                                            "links": {"next": <url or null>}}, ascending by
                                            (updated_at, id), records with updated_at >= since
    POST /ws/orders                         SOAP 1.1, WS-Security UsernameToken; GetOrders with
                                            <since>, <page>, <size>; a Fault when refused
    GET  /v1/public/rates                   no login: {"data": [...]} exchange rates
    POST /admin/orders                      the lab's lever: a JSON list of orders to add or
                                            change (by id); an order without updated_at gets now
    POST /admin/reset                       back to the seed (and no hooks)
    POST /hooks                             a webhook receiver (track 04.4): keeps each body
    GET  /admin/hooks                       the bodies /hooks received, oldest first
    GET  /healthz

Credentials come from the environment: API_TOKEN, SOAP_USER, SOAP_PASSWORD. Standard library
only; it serves one lab, not production traffic.
"""
import copy
import json
import os
import re
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlencode, urlparse
from xml.sax.saxutils import escape

API_TOKEN = os.environ.get("API_TOKEN", "lab-api-token")
SOAP_USER = os.environ.get("SOAP_USER", "lab-soap")
SOAP_PASSWORD = os.environ.get("SOAP_PASSWORD", "lab-soap-password")

SEED = [
    {"id": 1, "customer": "Ada", "amount": 12.50, "status": "paid", "updated_at": "2026-11-01T09:00:00Z"},
    {"id": 2, "customer": "Grace", "amount": 3.00, "status": "pending", "updated_at": "2026-11-01T09:00:00Z"},
    {"id": 3, "customer": "Linus", "amount": 99.99, "status": "paid", "updated_at": "2026-11-01T09:00:00Z"},
    {"id": 4, "customer": "Margaret", "amount": 45.00, "status": "paid", "updated_at": "2026-11-01T10:30:00Z"},
    {"id": 5, "customer": "Dennis", "amount": 18.00, "status": "pending", "updated_at": "2026-11-01T11:15:00Z"},
    {"id": 6, "customer": "Barbara", "amount": 19.99, "status": "paid", "updated_at": "2026-11-01T12:00:00Z"},
    {"id": 7, "customer": "Ken", "amount": 21.00, "status": "refunded", "updated_at": "2026-11-01T13:45:00Z"},
]
RATES = [{"currency": "GBP", "per_usd": 0.79}, {"currency": "EUR", "per_usd": 0.92}, {"currency": "MYR", "per_usd": 4.46}]

LOCK = threading.Lock()
ORDERS = copy.deepcopy(SEED)
HOOKS = []


def now_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def select(since, offset, size):
    """Orders at or after `since`, ascending by (updated_at, id): RFC 3339 in one format sorts as text."""
    with LOCK:
        rows = sorted((o for o in ORDERS if not since or o["updated_at"] >= since),
                      key=lambda o: (o["updated_at"], o["id"]))
        return copy.deepcopy(rows[offset:offset + size]), offset + size < len(rows)


class Handler(BaseHTTPRequestHandler):
    server_version = "lab-api/1"

    def log_message(self, fmt, *args):  # one line a request, no query (it may carry a cursor)
        print(f"{self.command} {urlparse(self.path).path} {args[1] if len(args) > 1 else ''}", flush=True)

    def send(self, status, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else (json.dumps(body) if ctype == "application/json" else body).encode()
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else b""

    def do_GET(self):
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        if url.path == "/healthz":
            return self.send(200, {"ok": True})
        if url.path == "/admin/hooks":
            with LOCK:
                return self.send(200, {"hooks": list(HOOKS)})
        if url.path == "/v1/public/rates":
            return self.send(200, {"data": RATES})
        if url.path == "/v1/orders":
            if self.headers.get("Authorization") != f"Bearer {API_TOKEN}":
                return self.send(401, {"error": "missing or wrong bearer token"})
            try:
                size = max(1, min(int(q.get("size", "3")), 100))
                offset = max(0, int(q.get("offset", "0")))
            except ValueError:
                return self.send(400, {"error": "size and offset are integers"})
            since = q.get("updated_since", "")
            items, more = select(since, offset, size)
            nxt = None
            if more:
                params = {"size": size, "offset": offset + size}
                if since:
                    params["updated_since"] = since
                nxt = f"/v1/orders?{urlencode(params)}"
            return self.send(200, {"data": {"items": items}, "links": {"next": nxt}})
        return self.send(404, {"error": "not found"})

    def do_POST(self):
        url = urlparse(self.path)
        if url.path == "/admin/orders":
            # Every row is checked before any is applied: the endpoints sort by (updated_at, id), so
            # an id must be an integer and a stamp RFC 3339 in UTC (`...Z`), or the order breaks.
            try:
                rows = json.loads(self.body() or b"[]")
                assert isinstance(rows, list)
                for r in rows:
                    assert isinstance(r, dict) and type(r.get("id")) is int
                    if "updated_at" in r:
                        stamp = r["updated_at"]
                        assert isinstance(stamp, str) and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", stamp)
                        datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%SZ")
            except (ValueError, AssertionError):
                return self.send(400, {"error": "a JSON list of orders, each with an integer id and, "
                                                "if given, updated_at as YYYY-MM-DDTHH:MM:SSZ"})
            with LOCK:
                for r in rows:
                    r.setdefault("updated_at", now_utc())
                    old = next((o for o in ORDERS if o["id"] == r["id"]), None)
                    if old:
                        old.update(r)
                    else:
                        ORDERS.append({"customer": None, "amount": None, "status": "new", **r})
                count = len(ORDERS)
            return self.send(200, {"orders": count})
        if url.path == "/admin/reset":
            with LOCK:
                ORDERS[:] = copy.deepcopy(SEED)
                HOOKS.clear()
            return self.send(200, {"orders": len(SEED)})
        if url.path == "/hooks":
            raw = self.body().decode("utf-8", "replace")
            try:
                body = json.loads(raw)
            except ValueError:
                body = raw
            with LOCK:
                HOOKS.append(body)
            return self.send(200, {"ok": True})
        if url.path == "/ws/orders":
            return self.soap(self.body().decode("utf-8", "replace"))
        return self.send(404, {"error": "not found"})

    def soap(self, env):
        def fault(code, text):
            body = (f'<?xml version="1.0"?><soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">'
                    f"<soap:Body><soap:Fault><faultcode>{code}</faultcode><faultstring>{escape(text)}</faultstring>"
                    f"</soap:Fault></soap:Body></soap:Envelope>")
            return self.send(500, body, "text/xml; charset=utf-8")

        def tag(name):
            m = re.search(rf"<(?:\w+:)?{name}\b[^>]*>(.*?)</(?:\w+:)?{name}>", env, re.S)
            return m.group(1).strip() if m else None

        if tag("Username") != SOAP_USER or tag("Password") != SOAP_PASSWORD:
            return fault("soap:Client", "authentication failed: check the UsernameToken")
        if tag("GetOrders") is None:
            return fault("soap:Client", "unknown operation: this service has GetOrders")
        try:
            page = max(1, int(tag("page") or "1"))
            size = max(1, min(int(tag("size") or "3"), 100))
        except ValueError:
            return fault("soap:Client", "page and size are integers")
        items, _ = select(tag("since") or "", (page - 1) * size, size)
        orders = "".join(
            f'<Order id="{o["id"]}"><Customer>{escape(str(o["customer"]))}</Customer>'
            f"<Amount>{o['amount']}</Amount><Status>{escape(o['status'])}</Status>"
            f"<UpdatedAt>{o['updated_at']}</UpdatedAt></Order>" for o in items)
        body = ('<?xml version="1.0"?><soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">'
                f'<soap:Body><GetOrdersResponse xmlns="urn:shop">{orders}</GetOrdersResponse></soap:Body></soap:Envelope>')
        return self.send(200, body, "text/xml; charset=utf-8")


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    print(f"lab-api on :{port}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
