"""One in-memory node for the logical clocks lab. Only the standard library is needed."""
import json
import os
import threading
import time
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import count
from queue import Queue
from urllib.parse import unquote, urlsplit
from uuid import uuid4

NODE_ID = os.environ["NODE_ID"]
PEERS = {addr.split(":")[0]: addr for addr in os.environ["PEERS"].split(",") if addr}


def covers(current, required):
    """An absent component counts as zero."""
    return all(current.get(peer, 0) >= value for peer, value in required.items())


def send_loop(address, outbox):
    """One FIFO worker per destination. A retry keeps its original sequence number."""
    for seq in count(1):
        kind, data = outbox.get()
        packet = json.dumps({"sender": NODE_ID, "seq": seq, "kind": kind, "data": data})
        while True:
            conn = HTTPConnection(address, timeout=0.8)
            try:
                conn.request("POST", "/deliver", packet, {"Content-Type": "application/json"})
                response = conn.getresponse()
                response.read()
                if response.status == 200:
                    break
            except (OSError, HTTPException):
                pass  # Either the packet or its acknowledgement may have been lost.
            finally:
                conn.close()
            time.sleep(0.1)


class Store:
    """Keep all concurrent versions. These clocks count writes to just one key."""
    def __init__(self):
        self.versions = {}
        self.last_write = {}

    def write(self, key, value, context):
        # The client may have seen only some of our versions. Preserve that distinction.
        vc = context.copy()
        vc[NODE_ID] = max(context.get(NODE_ID, 0), self.last_write.get(key, 0)) + 1
        version = {"value": value, "vc": vc}
        self.merge(key, version)
        return version

    def merge(self, key, version):
        vc = version["vc"]
        old = self.versions.get(key, [])
        if any(covers(v["vc"], vc) for v in old):
            return  # A duplicate or an old version arriving after its replacement.
        remaining = [v for v in old if not covers(vc, v["vc"])]
        self.versions[key] = remaining + [version]
        self.last_write[key] = max(self.last_write.get(key, 0), vc.get(NODE_ID, 0))


class Snapshot:
    """A local Chandy-Lamport recording, independent of other snapshots."""
    def __init__(self, balance):
        self.balance = balance
        self.open_channels = set(PEERS)
        self.in_flight = {peer: [] for peer in PEERS}

    def result(self):
        return {"done": not self.open_channels, "balance": self.balance,
                "in_flight": {p: amounts.copy() for p, amounts in self.in_flight.items()}}


class Node:
    def __init__(self):
        self.lock = threading.Lock()
        self.outboxes = {peer: Queue() for peer in PEERS}
        self.received = {peer: 0 for peer in PEERS}
        self.lamport = 0
        self.vc = {NODE_ID: 0}
        self.log = []
        self.seen = {}  # Delivered messages per author, not the number of clock events.
        self.pending = []
        self.store = Store()
        self.balance = 1000
        self.snapshots = {}

    def start_workers(self):
        for peer, address in PEERS.items():
            threading.Thread(target=send_loop, args=(address, self.outboxes[peer]),
                             daemon=True).start()

    def broadcast(self, kind, data):
        for outbox in self.outboxes.values():
            outbox.put((kind, data))

    def say(self, text):
        self.lamport += 1
        self.vc[NODE_ID] += 1
        message = {"text": text, "from": NODE_ID, "lamport": self.lamport,
                   "vc": self.vc.copy(), "seen": self.seen.copy()}
        self.show(message)
        self.broadcast("chat", message)
        self.drain_pending()

    def show(self, message):
        author = message["from"]
        self.log.append(message)
        self.seen[author] = self.seen.get(author, 0) + 1

    def drain_pending(self):
        # One delivery may unlock an earlier arrival. Only visible messages tick the clocks.
        while self.pending:
            for i, message in enumerate(self.pending):
                if covers(self.seen, message["seen"]):
                    self.receive_chat(self.pending.pop(i))
                    break
            else:
                return

    def receive_chat(self, message):
        self.lamport = max(self.lamport, message["lamport"]) + 1
        for peer, value in message["vc"].items():
            self.vc[peer] = max(self.vc.get(peer, 0), value)
        self.vc[NODE_ID] += 1
        self.show(message)

    def record(self, sid):
        # The lock keeps future transfers behind the marker on every outgoing queue.
        self.snapshots[sid] = Snapshot(self.balance)
        self.broadcast("marker", sid)

    def receive_marker(self, sender, sid):
        if sid not in self.snapshots:
            self.record(sid)
        # The channel of the first marker is empty. Later markers finish other channels.
        self.snapshots[sid].open_channels.discard(sender)

    def receive_money(self, sender, amount):
        self.balance += amount
        for snapshot in self.snapshots.values():
            if sender in snapshot.open_channels:
                snapshot.in_flight[sender].append(amount)

    def deliver(self, packet):
        sender, seq = packet["sender"], packet["seq"]
        if sender not in PEERS or type(seq) is not int or seq < 1:
            return 400, {"error": "invalid channel"}
        if seq <= self.received[sender]:
            return 200, {}  # Already processed. Acknowledge without another event.
        if seq != self.received[sender] + 1:
            return 409, {"error": "missing earlier packet"}

        kind, data = packet["kind"], packet["data"]
        if kind == "chat":
            self.pending.append(data)
            self.drain_pending()
        elif kind == "write":
            self.store.merge(data["key"], data["version"])
        elif kind == "transfer":
            self.receive_money(sender, data)
        elif kind == "marker":
            self.receive_marker(sender, data)
        else:
            return 400, {"error": "unknown packet type"}
        self.received[sender] = seq
        return 200, {}

    def request(self, method, path, body):
        # Called under the node lock. Only enqueue outgoing packets here, never wait for IO.
        if path.startswith("/kv/") and len(path) > 4:
            key = unquote(path[4:])
            if method == "GET":
                return 200, {"versions": self.store.versions.get(key, [])}
            if method == "PUT":
                context = body.get("context", {})
                if not isinstance(context, dict) or any(
                    type(v) is not int or v < 0 for v in context.values()
                ):
                    return 400, {"error": "invalid context"}
                version = self.store.write(key, body["value"], context)
                self.broadcast("write", {"key": key, "version": version})
                return 200, version

        if method == "GET":
            if path == "/health":
                return 200, {"node": NODE_ID}
            if path == "/log":
                return 200, {"messages": self.log.copy()}
            if path == "/balance":
                return 200, {"balance": self.balance}
            if path.startswith("/snapshot/"):
                snapshot = self.snapshots.get(path.removeprefix("/snapshot/"))
                if snapshot is None:
                    return 404, {"error": "unknown snapshot"}
                return 200, snapshot.result()
        if method == "POST":
            if path == "/say":
                if not isinstance(body.get("text"), str):
                    return 400, {"error": "text must be a string"}
                self.say(body["text"])
                return 200, {}
            if path == "/deliver":
                return self.deliver(body)
            if path == "/transfer":
                target, amount = body["to"], body["amount"]
                if target not in PEERS or type(amount) is not int or not 0 < amount <= self.balance:
                    return 400, {"error": "invalid destination or amount"}
                self.balance -= amount
                self.outboxes[target].put(("transfer", amount))
                return 200, {}
            if path == "/snapshot":
                sid = uuid4().hex
                self.record(sid)
                return 200, {"id": sid}
        return 404, {"error": "not found"}


class Handler(BaseHTTPRequestHandler):
    def handle_json(self):
        try:
            size = int(self.headers.get("Content-Length", 0))
            if size < 0:
                raise ValueError
            body = json.loads(self.rfile.read(size) or "{}")
            if not isinstance(body, dict):
                raise ValueError
            with node.lock:
                status, result = node.request(self.command, urlsplit(self.path).path, body)
        except (KeyError, ValueError, TypeError):
            status, result = 400, {"error": "invalid request"}

        data = json.dumps(result).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = do_PUT = handle_json

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    node = Node()
    node.start_workers()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
