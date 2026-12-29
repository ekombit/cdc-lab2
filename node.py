"""In-memory replicated node with logical clocks and consistent snapshots.

An outbound FIFO per peer is the transport channel. Retries never overtake an
earlier event on that channel; a receiver deduplicates acknowledged retries.
"""

import json
import os
import queue
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


NODE_ID = os.environ["NODE_ID"]
PEERS = {}
for address in os.environ["PEERS"].split(","):
    if address:
        name, host = address.split("@", 1) if "@" in address else (address.split(":")[0], address)
        PEERS[name] = host
lock = threading.RLock()
outbound = {peer: queue.Queue() for peer in PEERS}
lamport = 0
vector = Counter()
messages = []
delivered = Counter()
known = set()
pending = {}
versions = {}
key_counters = Counter()
balance = 1000
snapshots = {}
received_transfers = set()


def send(peer, event):
    outbound[peer].put(event)


def broadcast(event):
    for peer in PEERS:
        send(peer, event)


def worker(peer, address):
    channel = outbound[peer]
    while True:
        event = channel.get()
        data = json.dumps(event).encode("utf-8")
        request = urllib.request.Request(
            f"http://{address}/internal", data=data,
            headers={"Content-Type": "application/json"}, method="POST",
        )
        while True:
            try:
                with urllib.request.urlopen(request, timeout=0.45) as response:
                    if response.status == 200:
                        break
            except (OSError, urllib.error.HTTPError):
                pass
            time.sleep(0.1)
        channel.task_done()


def before(left, right):
    """True if the first vector strictly precedes the second."""
    coordinates = left.keys() | right.keys()
    return (all(left.get(k, 0) <= right.get(k, 0) for k in coordinates)
            and any(left.get(k, 0) < right.get(k, 0) for k in coordinates))


def incorporate(key, entry):
    current = versions.setdefault(key, [])
    clock = entry["vc"]
    key_counters[key] = max(key_counters[key], clock.get(NODE_ID, 0))
    if any(before(clock, other["vc"]) or clock == other["vc"] for other in current):
        return
    versions[key] = [old for old in current if not before(old["vc"], clock)] + [entry]


def deliver(event):
    global lamport
    item = event["message"]
    if item["id"] in known:
        return
    if any(delivered[origin] < count for origin, count in event["seen"].items()):
        pending[item["id"]] = event
        return
    known.add(item["id"])
    pending.pop(item["id"], None)
    lamport = max(lamport, item["lamport"]) + 1
    for origin, count in item["vc"].items():
        vector[origin] = max(vector[origin], count)
    vector[NODE_ID] += 1
    delivered[item["from"]] += 1
    messages.append(item)
    while True:
        ready = next((event for event in pending.values()
                      if all(delivered[origin] >= count
                             for origin, count in event["seen"].items())), None)
        if ready is None:
            break
        deliver(ready)


def start_snapshot(identifier, incoming=None):
    """Record state once, then put a marker behind prior outbound events."""
    if identifier in snapshots:
        return
    channels = {peer: [] for peer in PEERS}
    open_channels = set(PEERS)
    if incoming is not None:
        open_channels.discard(incoming)
    snapshots[identifier] = {"balance": balance, "in_flight": channels,
                             "open": open_channels}
    broadcast({"type": "marker", "id": identifier, "from": NODE_ID})


def receive(event):
    global balance
    kind = event.get("type")
    if kind == "chat":
        deliver(event)
    elif kind == "write":
        incorporate(event["key"], event["version"])
    elif kind == "transfer":
        if event["id"] in received_transfers:
            return
        received_transfers.add(event["id"])
        amount = event["amount"]
        for snapshot in snapshots.values():
            if event["from"] in snapshot["open"]:
                snapshot["in_flight"][event["from"]].append(amount)
        balance += amount
    elif kind == "marker":
        identifier = event["id"]
        if identifier not in snapshots:
            start_snapshot(identifier, event["from"])
        else:
            snapshots[identifier]["open"].discard(event["from"])
    else:
        raise ValueError("unknown internal event")


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        with lock:
            if self.path == "/health":
                return self.reply(200, {"node": NODE_ID})
            if self.path == "/log":
                return self.reply(200, {"messages": list(messages)})
            if self.path.startswith("/kv/"):
                return self.reply(200, {"versions": list(versions.get(self.path[4:], []))})
            if self.path == "/balance":
                return self.reply(200, {"balance": balance})
            if self.path.startswith("/snapshot/"):
                snapshot = snapshots.get(self.path[len("/snapshot/"):])
                if snapshot is None:
                    return self.reply(404, {"error": "unknown snapshot"})
                return self.reply(200, {"done": not snapshot["open"],
                                        "balance": snapshot["balance"],
                                        "in_flight": snapshot["in_flight"]})
        self.reply(404, {"error": "unknown endpoint"})

    def do_POST(self):
        global lamport, balance
        try:
            body = self.body()
            with lock:
                if self.path == "/internal":
                    receive(body)
                    return self.reply(200, {"ok": True})
                if self.path == "/say":
                    if not isinstance(body.get("text"), str):
                        return self.reply(400, {"error": "text must be a string"})
                    seen = dict(delivered)
                    lamport += 1
                    vector[NODE_ID] += 1
                    item = {"id": f"{NODE_ID}:{uuid.uuid4().hex}", "text": body["text"],
                            "from": NODE_ID, "lamport": lamport, "vc": dict(vector)}
                    known.add(item["id"])
                    delivered[NODE_ID] += 1
                    messages.append(item)
                    broadcast({"type": "chat", "message": item, "seen": seen})
                    return self.reply(200, {"id": item["id"]})
                if self.path == "/transfer":
                    target, amount = body.get("to"), body.get("amount")
                    if target not in PEERS or type(amount) is not int or amount <= 0:
                        return self.reply(400, {"error": "invalid transfer"})
                    balance -= amount
                    send(target, {"type": "transfer", "id": uuid.uuid4().hex,
                                  "from": NODE_ID, "amount": amount})
                    return self.reply(200, {"balance": balance})
                if self.path == "/snapshot":
                    identifier = f"{NODE_ID}:{uuid.uuid4().hex}"
                    start_snapshot(identifier)
                    return self.reply(200, {"id": identifier})
        except (ValueError, TypeError, json.JSONDecodeError) as exc:
            return self.reply(400, {"error": str(exc)})
        self.reply(404, {"error": "unknown endpoint"})

    def do_PUT(self):
        try:
            body = self.body()
            if not self.path.startswith("/kv/") or not isinstance(body.get("context", {}), dict):
                return self.reply(400, {"error": "invalid write"})
            with lock:
                key = self.path[4:]
                clock = dict(body.get("context", {}))
                key_counters[key] = max(key_counters[key], clock.get(NODE_ID, 0)) + 1
                clock[NODE_ID] = key_counters[key]
                entry = {"value": body["value"], "vc": clock}
                incorporate(key, entry)
                broadcast({"type": "write", "key": key, "version": entry})
                return self.reply(200, {"vc": clock})
        except (KeyError, ValueError, TypeError, json.JSONDecodeError) as exc:
            return self.reply(400, {"error": str(exc)})

    def log_message(self, *args):
        pass


for name, address in PEERS.items():
    threading.Thread(target=worker, args=(name, address), daemon=True).start()

ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", "8000"))), Handler).serve_forever()
