#!/usr/bin/env python3
"""Redacts a customer and rotates both key sets under load, then shows the books unchanged.

    docker compose -f docker-compose.yml -f examples/key-rotation.compose.yml --profile pair up -d
    ./examples/key-rotation.py

The stack is the compose file's two instances, app and app2, with the settings in
examples/key-rotation.compose.yml: an operator key, a 30 s archive delay and a 5 s re-encryption
pass. The run:

1. registers a webhook endpoint for acme pointing at a receiver this script runs, which checks
   the signature of every delivery against the one secret the endpoint was created with;
2. creates a merchant API key for acme through the operator API and seeds SEED orders, half for
   acme with that key and half for globex with its demo key, each with its own address, and six
   orders of one customer in every finished state: completed, partly refunded, fully refunded and
   declined. It waits until every one of them is finished and archived, and records the books:
   each order as the API shows it without its address, and each one's operations at the fake
   providers;
3. starts the load: LIVE_RATE orders a second over both instances and both merchants, and reads
   of seeded orders that check the address comes back as it was posted. Meanwhile it:
   - rotates acme's API key: creates a new one, waits for both instances to load it, moves the
     load to it and revokes the old one;
   - redeploys both instances, one at a time, with PAYFLOW_SECRET_KEYS "demo1,demo2" (both open
     demo2, demo1 still seals);
   - redacts the customer's six orders, archived as they are;
   - redeploys with "demo2,demo1" (demo2 seals) and waits until nothing in orders, the archive or
     the webhook secrets is sealed with demo1;
   - redeploys with "demo2" alone.
   The stack starts on demo1 alone, as the compose override has it, and this run leaves it on
   demo2 alone. A run that finds it there rotates back the same way, from demo2 to demo1.
4. stops the load, waits for every order to finish, and checks:
   - no request failed: every answer was the one asked for, the old API key was never refused
     before it was revoked, and the new one never after it was handed out. A request that finds
     its instance stopping goes to the other one with the same Idempotency-Key, as in
     rolling-restart.py, and those failovers are counted;
   - the old API key is refused by both instances after the revocation;
   - every seeded order reads as recorded on both instances, address included, except the
     customer's, which read the same without their address;
   - the books are unchanged: every seeded order's amounts, tenders, refunds, shipment and state,
     and its operations at the providers, are what they were before the run; every order made
     under load completed and was authorized and captured once for its amount;
   - none of the customer's original values (name, street lines, city, postal code) is in any
     table (a data-only pg_dump of the whole database, which before the redaction finds them), in
     the logs of any container, in any message on the broker, or in any webhook delivery; no key
     the run used or made is in any log;
   - every webhook delivery verified, and some arrived during each redeploy.

Python 3.10+ standard library only. Exits non-zero and says why when a check fails.
"""

from __future__ import annotations

import base64
import concurrent.futures
import hashlib
import hmac
import json
import os
import random
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
COMPOSE = ["docker", "compose", "-f", str(HERE.parent / "docker-compose.yml"),
           "-f", str(HERE / "key-rotation.compose.yml"), "--profile", "pair"]

INSTANCES = {
    "app": os.environ.get("API_1", f"http://127.0.0.1:{os.environ.get('PAYFLOW_HOST_PORT', '8080')}"),
    "app2": os.environ.get("API_2", f"http://127.0.0.1:{os.environ.get('PAYFLOW_HOST_PORT_2', '8180')}"),
}
MANAGEMENT = {
    "app": f"http://127.0.0.1:{os.environ.get('PAYFLOW_HOST_MANAGEMENT_PORT', '8081')}",
    "app2": f"http://127.0.0.1:{os.environ.get('PAYFLOW_HOST_MANAGEMENT_PORT_2', '8181')}",
}
SIM = os.environ.get("SIM", f"http://127.0.0.1:{os.environ.get('PAYFLOW_HOST_SIMULATOR_PORT', '8090')}")
SIM_KEY = os.environ.get("SIM_KEY", "sim_demo_key_0123456789abcdef")
OPS_KEY = os.environ.get("OPS_KEY", "pf_demo_ops_0123456789abcdefghijklmnopqrs")
GLOBEX_KEY = os.environ.get("GLOBEX_KEY", "pf_demo_globex_0123456789abcdefghijklmn")
# The compose file's sealing key, and a second one for this run to rotate to.
DEMO1 = "demo1:6SESHIaAXr92bIP1ZBFECEExYXwpKSed9/vzlyeuzGk="
DEMO2 = "demo2:" + os.environ.get("DEMO2_KEY", "1WKW8vzSY9Oeq/gKTpEouSdAY5iHaFg0Bse2rTxBE6U=")
SEED = int(os.environ.get("SEED", "2000"))
CREATORS = int(os.environ.get("CREATORS", "16"))
LIVE_RATE = float(os.environ.get("LIVE_RATE", "40"))
LIVE_THREADS = 4
READERS = 2
# The receiver listens on every interface of this machine; containers reach it as
# host.docker.internal (see the compose override).
HOOK_PORT = int(os.environ.get("HOOK_PORT", "8099"))
API_KEY_TTL = 5.0  # payflow.api-key-cache.ttl on the stack
SETTLE_TIMEOUT = float(os.environ.get("SETTLE_TIMEOUT", "300"))
FAILOVER_TIMEOUT = 60.0

TERMINAL = {"COMPLETED", "FAILED", "CANCELLED", "PARTIALLY_REFUNDED", "REFUNDED"}
SKU = "kr-widget"
# Fields of an order that a redaction or a rotation may change; everything else is the books.
NOT_BOOKS = {"shipping_address", "redacted_at", "updated_at"}


class Failed(Exception):
    pass


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def http(method: str, url: str, key: str | None = None, body: dict | None = None,
         headers: dict | None = None, timeout: float = 10) -> tuple[int, dict, dict | str]:
    data = None if body is None else json.dumps(body).encode()
    h = {"Accept": "application/json"}
    if body is not None:
        h["Content-Type"] = "application/json"
    if key:
        h["Authorization"] = f"Bearer {key}"
    h.update(headers or {})
    req = urllib.request.Request(url, data=data, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            ctype = r.headers.get("Content-Type", "")
            return r.status, dict(r.headers), (json.loads(raw) if raw and "json" in ctype
                                               else raw.decode(errors="replace"))
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            parsed = json.loads(raw) if raw else {}
        except ValueError:
            parsed = {"raw": raw.decode(errors="replace")}
        return e.code, dict(e.headers), parsed


class Stats:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.requests = 0
        self.failovers = 0
        self.throttled = 0
        self.failures: list[str] = []

    def add(self, **kw: int) -> None:
        with self.lock:
            for k, v in kw.items():
                setattr(self, k, getattr(self, k) + v)

    def fail(self, what: str) -> None:
        with self.lock:
            self.failures.append(what)


STATS = Stats()
CLEANUP: list = []


def call(prefer: str, method: str, path: str, key: str, body: dict | None = None,
         headers: dict | None = None) -> tuple[int, dict, dict]:
    """Sends to `prefer`, and to the other instance whenever the one tried is down or stopping."""
    names = [prefer] + [n for n in INSTANCES if n != prefer]
    deadline = time.monotonic() + FAILOVER_TIMEOUT
    attempt = 0
    while True:
        name = names[attempt % 2]
        try:
            status, h, parsed = http(method, INSTANCES[name] + path, key, body, headers)
            if status == 429:
                STATS.add(throttled=1)
                time.sleep(min(float(h.get("Retry-After", "1")), 5.0))
                continue
            if status != 503:
                STATS.add(requests=1)
                return status, h, parsed
        except (urllib.error.URLError, ConnectionError, TimeoutError, OSError):
            pass
        attempt += 1
        STATS.add(failovers=1)
        if time.monotonic() > deadline:
            raise Failed(f"{method} {path}: neither instance answered for {FAILOVER_TIMEOUT:.0f} s")
        time.sleep(0.05 if attempt % 2 else 0.25)


def compose(*args: str, env: dict | None = None) -> str:
    out = subprocess.run(COMPOSE + list(args), capture_output=True, text=True,
                         env=dict(os.environ, **(env or {})))
    if out.returncode != 0:
        raise Failed(f"docker compose {' '.join(args)}: {out.stderr.strip()}")
    return out.stdout


def container_env(service: str, name: str) -> str | None:
    """A variable of the service's running container (the image has no shell to ask)."""
    cid = compose("ps", "-q", service).strip()
    env = subprocess.run(["docker", "inspect", "--format", "{{json .Config.Env}}", cid],
                         capture_output=True, text=True, check=True).stdout
    return next((e.split("=", 1)[1] for e in json.loads(env) if e.startswith(name + "=")), None)


def psql(sql: str) -> str:
    return compose("exec", "-T", "postgres", "psql", "-U", "payflow", "-d", "payflow", "-At",
                   "-v", "ON_ERROR_STOP=1", "-c", sql).strip()


def wait_ready(name: str, timeout: float = 120) -> float:
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        try:
            if http("GET", INSTANCES[name] + "/readyz", timeout=2)[0] == 200:
                return time.monotonic() - start
        except (urllib.error.URLError, ConnectionError, TimeoutError, OSError):
            pass
        time.sleep(0.2)
    raise Failed(f"{name} not ready after {timeout:.0f} s")


def sim_control(method: str, path: str, body: dict | None = None) -> dict:
    status, _, parsed = http(method, f"{SIM}/sim/control{path}", body=body,
                             headers={"Authorization": f"Bearer {SIM_KEY}"})
    if status not in (200, 204):
        raise Failed(f"simulator {method} {path}: HTTP {status}")
    return parsed if isinstance(parsed, dict) else {}


def ops(method: str, path: str, body: dict | None = None) -> dict:
    status, _, parsed = http(method, MANAGEMENT["app"] + path, OPS_KEY, body)
    if status not in (200, 201):
        raise Failed(f"operator {method} {path}: HTTP {status} {parsed}")
    return parsed


# ---------------------------------------------------------------------------------------------
# Merchants, addresses and orders


class Keys:
    """The key each merchant's requests use; acme's changes when its key is rotated."""

    def __init__(self, acme: str) -> None:
        self.lock = threading.Lock()
        self.current = {"acme": acme, "globex": GLOBEX_KEY}

    def get(self, merchant: str) -> str:
        with self.lock:
            return self.current[merchant]

    def set(self, merchant: str, key: str) -> None:
        with self.lock:
            self.current[merchant] = key


def address(run: str, i: int) -> dict:
    return {"name": f"Shopper {run} {i}", "line1": f"{i} Orchard Lane {run}",
            "city": f"Townsville {run}", "postal_code": f"TV{i:05d}", "country": "NL"}


def customer_address(run: str) -> dict:
    # Every value carries the run id, so a scan finds this run's customer and nothing older.
    return {"name": f"Ada Quillfeather {run}", "line1": f"17 Lantern Row {run}",
            "line2": f"Flat 4B-{run}", "city": f"Port Wexley {run}",
            "postal_code": f"WX7-{run}", "country": "NL"}


def personal_values(addr: dict) -> list[str]:
    return [v for k, v in addr.items() if k != "country"]


def create(keys: Keys, merchant: str, ref: str, amount: int, addr: dict, prefer: str,
           method: str = "pm_card_ok") -> dict:
    body = {"items": [{"sku": SKU, "quantity": 2, "unit_amount": amount}], "currency": "EUR",
            "merchant_reference": ref, "shipping_address": addr, "payment_method": method}
    status, _, order = call(prefer, "POST", "/v1/orders", keys.get(merchant), body,
                            {"Idempotency-Key": str(uuid.uuid4())})
    if status != 201:
        raise Failed(f"create {ref}: HTTP {status} {order}")
    return {"id": order["id"], "merchant": merchant, "ref": ref, "amount": 2 * amount,
            "address": addr}


def get_order(keys: Keys, order: dict, prefer: str) -> dict:
    status, _, got = call(prefer, "GET", f"/v1/orders/{order['id']}", keys.get(order["merchant"]))
    if status != 200:
        raise Failed(f"GET {order['id']}: HTTP {status} {got}")
    return got


def books(view: dict) -> dict:
    return {k: v for k, v in view.items() if k not in NOT_BOOKS}


def ledger(order_id: str) -> dict:
    q = urllib.parse.urlencode({"reference": order_id})
    return sim_control("GET", f"/ledger?{q}")


def wait_terminal(keys: Keys, orders: list[dict], timeout: float = SETTLE_TIMEOUT) -> dict:
    deadline = time.monotonic() + timeout
    pending = {o["id"]: o for o in orders}
    views: dict[str, dict] = {}
    with concurrent.futures.ThreadPoolExecutor(CREATORS) as pool:
        while pending:
            got = list(pool.map(lambda o: get_order(keys, o, "app"), pending.values()))
            for v in got:
                if v["state"] in TERMINAL:
                    views[v["id"]] = v
                    pending.pop(v["id"])
            if pending and time.monotonic() > deadline:
                raise Failed(f"{len(pending)} orders not finished after {timeout:.0f} s")
            if pending:
                time.sleep(1)
    return views


def wait_refunded(keys: Keys, order: dict, state: str, timeout: float = 60) -> None:
    deadline = time.monotonic() + timeout
    while (got := get_order(keys, order, "app"))["state"] != state:
        if time.monotonic() > deadline:
            raise Failed(f"{order['id']} is {got['state']} {timeout:.0f} s after its refund, not {state}")
        time.sleep(0.5)


def refund(keys: Keys, order: dict, amount: int) -> None:
    body = {"amount": amount}
    status, _, r = call("app", "POST", f"/v1/orders/{order['id']}/refunds",
                        keys.get(order["merchant"]), body, {"Idempotency-Key": str(uuid.uuid4())})
    if status not in (201, 202):
        raise Failed(f"refund of {order['id']}: HTTP {status} {r}")


# ---------------------------------------------------------------------------------------------
# The webhook receiver


class Receiver:
    """Takes deliveries on /hooks/<run>. Other paths are endpoints of earlier runs: answered 204
    so they stop retrying, and not counted."""

    def __init__(self, run: str) -> None:
        self.path = f"/hooks/{run}"
        self.secret = ""
        self.lock = threading.Lock()
        self.deliveries: list[tuple[float, str, bytes]] = []  # (arrived, event type, body)
        self.bad: list[str] = []
        self.elsewhere = 0
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802 (http.server's name)
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                if self.path != outer.path:
                    with outer.lock:
                        outer.elsewhere += 1
                    self.send_response(204)
                    self.end_headers()
                    return
                ok = outer.verify(self.headers.get("Payflow-Signature", ""), body)
                with outer.lock:
                    if ok:
                        outer.deliveries.append((time.monotonic(),
                                                 self.headers.get("Payflow-Event-Type", ""), body))
                    else:
                        outer.bad.append(self.headers.get("Payflow-Delivery-Id", "?"))
                self.send_response(204 if ok else 400)
                self.end_headers()

            def log_message(self, *args: object) -> None:
                pass

        self.server = ThreadingHTTPServer(("0.0.0.0", HOOK_PORT), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def verify(self, header: str, body: bytes) -> bool:
        """The check in docs/webhooks.md: one t within five minutes, any v1 matching."""
        timestamp, sigs = None, []
        for part in header.split(","):
            k, _, v = part.strip().partition("=")
            if k == "t":
                timestamp = v
            elif k == "v1":
                sigs.append(v.encode())
        if timestamp is None or not timestamp.isdigit() or not sigs or not self.secret:
            return False
        if abs(time.time() - int(timestamp)) > 300:
            return False
        want = hmac.new(self.secret.encode(), timestamp.encode() + b"." + body,
                        hashlib.sha256).hexdigest().encode()
        return any(hmac.compare_digest(want, s) for s in sigs)

    def count_between(self, start: float, end: float) -> int:
        with self.lock:
            return sum(1 for t, _, _ in self.deliveries if start <= t <= end)


# ---------------------------------------------------------------------------------------------
# Load


class Load:
    """Creates orders on both instances and reads seeded ones back, checking their addresses."""

    def __init__(self, run: str, keys: Keys, seeded: list[dict], redacting: set[str],
                 redacted: set[str]) -> None:
        self.run = run
        self.keys = keys
        self.seeded = seeded
        self.redacting = redacting  # ids whose redaction has been sent
        self.redacted = redacted  # ids whose redaction has returned
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.created: list[dict] = []
        self.reads = 0
        self.errors: list[BaseException] = []
        self.threads = [threading.Thread(target=self._create, args=(t,), daemon=True)
                        for t in range(LIVE_THREADS)]
        self.threads += [threading.Thread(target=self._read, args=(t,), daemon=True)
                         for t in range(READERS)]

    def start(self) -> None:
        for t in self.threads:
            t.start()

    def join(self) -> None:
        self.stop.set()
        for t in self.threads:
            t.join()

    def _create(self, t: int) -> None:
        names = list(INSTANCES)
        i = t
        try:
            while not self.stop.is_set():
                merchant = "acme" if i % 2 == 0 else "globex"
                order = create(self.keys, merchant, f"kr-{self.run}-live-{i}", 100 + i % 900,
                               address(self.run, 1_000_000 + i), names[(i // 2) % 2])
                with self.lock:
                    self.created.append(order)
                i += LIVE_THREADS
                self.stop.wait(LIVE_THREADS / LIVE_RATE)
        except BaseException as e:  # reported by the main thread
            self.errors.append(e)

    def _read(self, t: int) -> None:
        names = list(INSTANCES)
        rnd = random.Random(t)
        n = 0
        try:
            while not self.stop.is_set():
                order = rnd.choice(self.seeded)
                was_redacted = order["id"] in self.redacted
                got = get_order(self.keys, order, names[n % 2])
                n += 1
                addr = got["shipping_address"]
                if addr == order["address"]:
                    if was_redacted:
                        STATS.fail(f"{order['id']} read with its address after its redaction")
                elif addr != {"country": order["address"]["country"]} or \
                        order["id"] not in self.redacting:
                    STATS.fail(f"{order['id']} read with address {addr}")
                with self.lock:
                    self.reads += 1
                self.stop.wait(0.02)
        except BaseException as e:
            self.errors.append(e)


# ---------------------------------------------------------------------------------------------
# Redeploys and checks


def redeploy(secret_keys: str, receiver: Receiver) -> list[str]:
    """Recreates app, then app2, with PAYFLOW_SECRET_KEYS set, waiting for each to be ready."""
    steps = []
    ids = ",".join(k.split(":")[0] for k in secret_keys.split(","))
    for name in INSTANCES:
        t0 = time.monotonic()
        compose("up", "-d", "--no-deps", "--force-recreate", "--timeout", "10", name,
                env={"PAYFLOW_SECRET_KEYS": secret_keys})
        ready = wait_ready(name)
        hooks = receiver.count_between(t0, time.monotonic())
        step = (f"{name} on [{ids}]: recreated and ready in {time.monotonic() - t0:.1f} s "
                f"(ready {ready:.1f} s after the new container started); "
                f"{hooks} webhooks delivered meanwhile")
        log(step)
        steps.append(step)
    return steps


def sealed_with(key_id: str) -> dict[str, int]:
    q = lambda t: f"SELECT count(*) FROM {t} WHERE split_part(shipping_address_sealed, ':', 3) = '{key_id}'"
    return {
        "orders": int(psql(q("orders"))),
        "orders_archive": int(psql(q("orders_archive"))),
        "webhook secrets": int(psql(
            f"SELECT count(*) FILTER (WHERE secret_key_id = '{key_id}') + "
            f"count(*) FILTER (WHERE previous_secret_key_id = '{key_id}') FROM webhook_endpoints")),
    }


def pending_gauge(name: str) -> float:
    status, _, text = http("GET", MANAGEMENT[name] + "/actuator/prometheus",
                           headers={"Accept": "text/plain"})
    if status != 200 or not isinstance(text, str):
        raise Failed(f"{name} metrics: HTTP {status}")
    m = re.search(r"^payflow_reencrypt_pending(?:\{[^}]*\})? (\S+)$", text, re.M)
    if not m:
        raise Failed(f"{name} exposes no payflow_reencrypt_pending")
    return float(m.group(1))


def database_dump() -> str:
    return compose("exec", "-T", "postgres", "pg_dump", "-U", "payflow", "-d", "payflow",
                   "--data-only", "--no-owner")


def tables_holding(dump: str, needles: list[str]) -> dict[str, int]:
    """Which tables' COPY blocks in a data-only dump hold any of the needles, and how many rows."""
    found: dict[str, int] = {}
    table = None
    for line in dump.splitlines():
        if line.startswith("COPY "):
            table = line.split()[1]
        elif line == "\\.":
            table = None
        elif table and any(n in line for n in needles):
            found[table] = found.get(table, 0) + 1
    return found


def broker_messages() -> str:
    topics = [t.split()[0] for t in
              compose("exec", "-T", "redpanda", "rpk", "topic", "list").splitlines()[1:] if t.strip()]
    out = []
    for topic in topics:
        out.append(compose("exec", "-T", "redpanda", "rpk", "topic", "consume", topic,
                           "-o", ":end", "-f", "%k %v\n"))
    return "\n".join(out)


def main() -> int:
    run = uuid.uuid4().hex[:8]
    log(f"run {run}: {SEED} seeded orders, {LIVE_RATE:.0f} orders a second under load")
    for name in INSTANCES:
        wait_ready(name)
    ring = {container_env(n, "PAYFLOW_SECRET_KEYS") for n in INSTANCES}
    if ring not in ({DEMO1}, {DEMO2}):
        raise Failed(f"both instances must be on demo1 alone or demo2 alone, not {ring}: bring the "
                     "stack up again without PAYFLOW_SECRET_KEYS set (up -d --force-recreate)")
    old_key, new_key = (DEMO1, DEMO2) if ring == {DEMO1} else (DEMO2, DEMO1)
    old_id, new_id = old_key.split(":")[0], new_key.split(":")[0]
    log(f"rotating the sealing key from {old_id} to {new_id}")
    for name, url in INSTANCES.items():
        version = http("GET", url + "/livez")[2]["components"]["build"]["details"]["version"]
        log(f"{name} runs payflow {version}")
    sim_control("PUT", f"/stock/{SKU}", {"available": 1_000_000_000})
    sim_control("DELETE", "/faults")

    # 1. acme's first key, made by an operator, and the webhook endpoint.
    old = ops("POST", "/ops/api-keys", {"merchant_id": "acme", "label": f"key-rotation {run} old"})
    keys = Keys(old["key"])
    time.sleep(API_KEY_TTL + 1)  # app2 loads it within one reload
    receiver = Receiver(run)
    status, _, endpoint = call("app", "POST", "/v1/webhook_endpoints", keys.get("acme"),
                               {"url": f"http://host.docker.internal:{HOOK_PORT}/hooks/{run}",
                                "enabled_events": ["*"]}, {"Idempotency-Key": str(uuid.uuid4())})
    if status != 201:
        raise Failed(f"webhook endpoint: HTTP {status} {endpoint}")
    receiver.secret = endpoint["secret"]
    # Removed however the run ends, so a later run's receiver doesn't get its deliveries.
    CLEANUP.append(lambda: call("app", "DELETE", f"/v1/webhook_endpoints/{endpoint['id']}",
                                keys.get("acme")))
    log(f"acme key {old['prefix']}... made by the operator; webhook endpoint {endpoint['id']}")

    # 2. Seed, with the customer's orders, then wait for them to finish and be archived.
    t0 = time.monotonic()
    names = list(INSTANCES)
    jobs = [("acme" if i % 2 == 0 else "globex", f"kr-{run}-{i}", 100 + random.randrange(9900),
             address(run, i), names[(i // 2) % 2]) for i in range(SEED)]
    with concurrent.futures.ThreadPoolExecutor(CREATORS) as pool:
        seeded = list(pool.map(lambda j: create(keys, *j), jobs))
    ada = customer_address(run)
    customer = [create(keys, "acme", f"kr-{run}-ada-{i}", 1000 + 100 * i, ada, names[i % 2],
                       "pm_card_insufficient_funds" if i == 3 else "pm_card_ok")
                for i in range(6)]
    log(f"created {len(seeded)} orders and the customer's {len(customer)} in "
        f"{time.monotonic() - t0:.1f} s")
    wait_terminal(keys, customer)
    refund(keys, customer[1], 500)  # partly refunded
    refund(keys, customer[2], customer[2]["amount"])  # fully refunded
    wait_refunded(keys, customer[1], "PARTIALLY_REFUNDED")
    wait_refunded(keys, customer[2], "REFUNDED")
    everything = seeded + customer
    views = wait_terminal(keys, everything)
    states = sorted(views[o["id"]]["state"] for o in customer)
    if states != ["COMPLETED", "COMPLETED", "COMPLETED", "FAILED", "PARTIALLY_REFUNDED", "REFUNDED"]:
        raise Failed(f"the customer's orders ended {states}")
    ids = ",".join(f"'{o['id']}'" for o in everything)
    deadline = time.monotonic() + 180
    while (archived := int(psql(f"SELECT count(*) FROM orders_archive WHERE id IN ({ids})"))) \
            < len(everything):
        if time.monotonic() > deadline:
            raise Failed(f"only {archived} of {len(everything)} orders archived after 180 s")
        time.sleep(2)
    log(f"all {len(everything)} finished and archived; the customer's are {states}")
    with concurrent.futures.ThreadPoolExecutor(CREATORS) as pool:
        views = dict(zip([o["id"] for o in everything],
                         pool.map(lambda o: get_order(keys, o, "app"), everything)))
        ledgers = dict(zip(views, pool.map(ledger, views)))
    for o in everything:
        if views[o["id"]]["shipping_address"] != o["address"]:
            raise Failed(f"{o['id']} reads address {views[o['id']]['shipping_address']}")
    before = {i: books(v) for i, v in views.items()}
    log(f"books recorded for {len(before)} orders; sealed with {old_id}: {sealed_with(old_id)}")

    dump = database_dump()
    found_before = tables_holding(dump, personal_values(ada))
    if not found_before:
        raise Failed("the customer's values are in no table before the redaction: the scan is blind")
    log(f"before the redaction the customer's values are in {found_before} (rows per table); "
        f"orders hold them sealed")

    # 3. The load, and the rotations under it.
    redacting: set[str] = set()
    redacted: set[str] = set()
    load = Load(run, keys, seeded + customer, redacting, redacted)
    load_start = time.monotonic()
    load.start()
    time.sleep(5)
    steps: list[str] = []

    new = ops("POST", "/ops/api-keys", {"merchant_id": "acme", "label": f"key-rotation {run} new"})
    time.sleep(API_KEY_TTL + 1)
    keys.set("acme", new["key"])
    time.sleep(2)  # requests already sent with the old key finish
    ops("POST", f"/ops/api-keys/{old['id']}/revoke")
    revoked_at = time.monotonic()
    steps.append(f"acme API key {old['prefix']}... replaced by {new['prefix']}... and revoked")
    log(steps[-1])
    time.sleep(API_KEY_TTL + 1)
    for name, url in INSTANCES.items():
        status = http("GET", url + "/v1/orders?limit=1", old["key"])[0]
        if status != 401:
            raise Failed(f"{name} answered {status} to the revoked key "
                         f"{time.monotonic() - revoked_at:.1f} s after the revocation")
    log("both instances refuse the revoked key")

    steps += redeploy(f"{old_key},{new_key}", receiver)

    t0 = time.monotonic()
    for o in customer:
        redacting.add(o["id"])
        status, _, got = call("app2", "POST", f"/v1/orders/{o['id']}/redact", keys.get("acme"),
                              None, {"Idempotency-Key": str(uuid.uuid4())})
        if status != 200 or got.get("shipping_address") != {"country": "NL"} or not got.get("redacted_at"):
            raise Failed(f"redact {o['id']}: HTTP {status} {got}")
        redacted.add(o["id"])
    steps.append(f"redacted the customer's {len(customer)} orders, archived as they were, in "
                 f"{(time.monotonic() - t0) * 1000:.0f} ms")
    log(steps[-1])

    steps += redeploy(f"{new_key},{old_key}", receiver)
    t0 = time.monotonic()
    deadline = t0 + 120
    while any(sealed_with(old_id).values()):
        if time.monotonic() > deadline:
            raise Failed(f"still sealed with {old_id} after 120 s: {sealed_with(old_id)}")
        time.sleep(1)
    time.sleep(6)  # one more pass on each instance, so both gauges are fresh
    gauges = {n: pending_gauge(n) for n in INSTANCES}
    if any(gauges.values()):
        raise Failed(f"payflow_reencrypt_pending is {gauges}")
    steps.append(f"nothing sealed with {old_id} {time.monotonic() - t0:.1f} s after the second "
                 f"redeploy; payflow_reencrypt_pending {gauges}; now sealed with {new_id}: "
                 f"{sealed_with(new_id)}")
    log(steps[-1])

    steps += redeploy(new_key, receiver)
    time.sleep(5)
    load.join()
    load_end = time.monotonic()
    for e in load.errors:
        raise e if isinstance(e, Failed) else Failed(f"load: {e!r}")
    log(f"load: {len(load.created)} orders created and {load.reads} seeded orders read over "
        f"{load_end - load_start:.0f} s; {STATS.requests} requests answered, {STATS.failovers} "
        f"failovers while an instance restarted, {STATS.throttled} rate limited and retried")
    if STATS.failures:
        raise Failed(f"{len(STATS.failures)} requests failed, e.g. {STATS.failures[:3]}")

    # 4. Everything settles; then the books, the scans and the webhooks.
    live_views = wait_terminal(keys, load.created)
    not_done = [i for i, v in live_views.items() if v["state"] != "COMPLETED"]
    if not_done:
        raise Failed(f"{len(not_done)} orders made under load did not complete, e.g. {not_done[:3]}")
    with concurrent.futures.ThreadPoolExecutor(CREATORS) as pool:
        problems = []
        for name in INSTANCES:
            after = dict(zip([o["id"] for o in everything],
                             pool.map(lambda o: get_order(keys, o, name), everything)))
            for o in everything:
                a = after[o["id"]]
                want = {"country": "NL"} if o in customer else o["address"]
                if a["shipping_address"] != want:
                    problems.append(f"{name}: {o['id']} reads address {a['shipping_address']}")
                if books(a) != before[o["id"]]:
                    problems.append(f"{name}: {o['id']} books changed: "
                                    f"{ {k: (before[o['id']].get(k), v) for k, v in books(a).items() if before[o['id']].get(k) != v} }")
                if (a.get("redacted_at") is not None) != (o in customer):
                    problems.append(f"{name}: {o['id']} redacted_at {a.get('redacted_at')}")
        ledgers_after = dict(zip(ledgers, pool.map(ledger, ledgers)))
        problems += [f"{i}: provider ledger changed" for i in ledgers if ledgers[i] != ledgers_after[i]]

        def live_ledger(o: dict) -> str | None:
            led = ledger(o["id"])
            ops_ = [(op["operation"], op["amount"]) for op in led["payment_operations"]]
            if ops_ != [("authorize", o["amount"]), ("capture", o["amount"])]:
                return f"{o['id']}: provider operations {ops_}"
            return None if led.get("reservation") and led.get("shipment") else f"{o['id']}: no reservation or shipment"

        problems += [p for p in pool.map(live_ledger, load.created) if p]
    if problems:
        raise Failed(f"{len(problems)} problems, e.g. {problems[:3]}")
    total = lambda vs, f: sum(f(v) for v in vs)
    captured = total(before.values(), lambda v: v["payment"]["captured_amount"] if v.get("payment") else 0)
    refunded = total(before.values(), lambda v: v["payment"]["refunded_amount"] if v.get("payment") else 0)
    log(f"books unchanged on both instances: {len(before)} orders, {captured} captured and "
        f"{refunded} refunded (minor units), every provider ledger as before; all "
        f"{len(load.created)} orders made under load completed, authorized and captured once")

    dump = database_dump()
    left = tables_holding(dump, personal_values(ada))
    if left:
        raise Failed(f"the customer's values are still in {left}")
    # Stored answers of endpoint creates still hold their secret sealed with the old key, as
    # designed: they expire after 24 hours, which is why a key goes a day after it stopped
    # sealing. Nothing else may.
    holders = tables_holding(dump, [f"sealed:v1:{old_id}:"])
    if set(holders) - {"public.idempotency_keys"} or \
            int(psql(f"SELECT count(*) FROM orders WHERE shipping_address_sealed LIKE '%:{old_id}:%'")) or \
            any(sealed_with(old_id).values()):
        raise Failed(f"values sealed with {old_id} remain: {holders}, {sealed_with(old_id)}")
    logs = compose("logs", "--no-color", "--no-log-prefix")
    broker = broker_messages()
    with receiver.lock:
        bodies = b"\n".join(b for _, _, b in receiver.deliveries).decode()
    for where, text in (("container logs", logs), ("broker messages", broker),
                        ("webhook deliveries", bodies)):
        hits = [v for v in personal_values(ada) if v in text]
        if hits:
            raise Failed(f"{len(hits)} of the customer's values in the {where}")
    secrets = [old["key"], new["key"], OPS_KEY, GLOBEX_KEY, endpoint["secret"],
               DEMO1.split(":", 1)[1], DEMO2.split(":", 1)[1]]
    leaked = [s[:6] + "..." for s in secrets if s in logs]
    if leaked:
        raise Failed(f"keys in the container logs: {leaked}")
    log(f"the customer's values are in no table ({len(dump) // 1024} KiB dumped), none of "
        f"{len(logs.splitlines())} log lines, none of the broker's messages and none of the "
        f"webhook deliveries; no key the run used is logged")

    # The endpoint gets every event of acme's orders, more than it is sent while the load runs,
    # so its deliveries catch up only now; wait for the last of them.
    t0 = time.monotonic()
    while True:
        status, _, page = call("app", "GET", f"/v1/webhook_endpoints/{endpoint['id']}/deliveries"
                               "?state=PENDING&limit=1", keys.get("acme"))
        if status != 200:
            raise Failed(f"delivery log: HTTP {status} {page}")
        if not page["data"]:
            break
        if time.monotonic() - t0 > SETTLE_TIMEOUT:
            raise Failed(f"webhook deliveries still pending {SETTLE_TIMEOUT:.0f} s after the load")
        time.sleep(1)
    drained = time.monotonic() - load_end
    with receiver.lock:
        types = {}
        for _, t, _ in receiver.deliveries:
            types[t] = types.get(t, 0) + 1
    if receiver.bad:
        raise Failed(f"{len(receiver.bad)} webhook deliveries failed the signature check")
    if types.get("order.redacted", 0) < len(customer):
        raise Failed(f"{types.get('order.redacted', 0)} order.redacted webhooks, want {len(customer)}")
    log(f"webhooks: {sum(types.values())} deliveries, every one signed with the endpoint's first "
        f"secret, {types.get('order.redacted', 0)} of them order.redacted; the last arrived "
        f"{drained:.0f} s after the load stopped")
    for step in steps:
        log(f"step: {step}")
    log("PASS")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Failed as e:
        log(f"FAIL: {e}")
        sys.exit(1)
    finally:
        for undo in CLEANUP:
            try:
                undo()
            except (Failed, OSError) as e:
                log(f"cleanup: {e}")
