"""One node of the cluster: chat, replicated store and logical clocks. Standard library only."""
import http.client
import json
import os
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                                             # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}        # {"node-b": "node-b:8000", ...}

BATCH = 100             # at most this many queued items in one request
SEND_TIMEOUT = 1        # packets to a cut node vanish, so a connection would hang forever
RETRY_DELAY = 0.2

# One lock protects all state below. It is never held during network calls.
lock = threading.RLock()


# ---------- Links: every item reaches every peer exactly once and in order ----------

class Link:
    """Outgoing FIFO queue to one peer, emptied by one background thread.

    Items are numbered. They stay in the queue until the peer confirms them (so nothing is lost),
    and the peer skips numbers it already has (so nothing is doubled).
    """

    def __init__(self, address):
        self.url = f"http://{address}/internal"
        self.queue = []                         # [[number, item], ...]
        self.last_number = 0
        self.not_empty = threading.Condition(lock)
        threading.Thread(target=self.run, daemon=True).start()

    def put(self, item):
        with lock:
            self.last_number += 1
            self.queue.append([self.last_number, item])
            self.not_empty.notify()

    def run(self):
        while True:
            with lock:
                while not self.queue:
                    self.not_empty.wait()
                batch = self.queue[:BATCH]
            try:
                body = json.dumps({"from": NODE_ID, "items": batch}).encode()
                urllib.request.urlopen(urllib.request.Request(self.url, body), timeout=SEND_TIMEOUT).close()
            except (OSError, http.client.HTTPException):    # refused, timed out, broken answer: send it again
                time.sleep(RETRY_DELAY)
                continue
            with lock:
                del self.queue[:len(batch)]


received = {p: 0 for p in PEERS}                # number of the last item processed from each peer


def broadcast(item):
    for link in links.values():
        link.put(item)


def receive(sender, items):
    with lock:
        for number, item in items:
            if number > received[sender]:       # otherwise a duplicate: our confirmation got lost
                received[sender] = number
                HANDLERS[item["type"]](sender, item)


# ---------- Vector clocks (a missing counter means 0) ----------

def maximum(x, y):
    return {n: max(x.get(n, 0), y.get(n, 0)) for n in x.keys() | y.keys()}


def covers(x, y):
    """True if x is equal to y or after it."""
    return all(x.get(n, 0) >= count for n, count in y.items())


# ---------- Chat ----------

lamport = 0
vector = {}                                     # events per node that this node knows about
log = []                                        # messages in the order this node shows them
shown = {}                                      # number of messages from each node in the log
waiting = []                                    # messages that arrived before something their sender had seen


def say(text):
    global lamport
    with lock:
        lamport += 1
        vector[NODE_ID] = vector.get(NODE_ID, 0) + 1
        message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vector)}
        item = {"type": "chat", "message": message, "seen": dict(shown)}
        add_to_log(message)
        broadcast(item)


def on_chat(sender, item):
    waiting.append(item)
    while True:                                 # every shown message can unblock others
        ready = next((i for i in waiting if can_show(i)), None)
        if ready is None:
            return
        waiting.remove(ready)
        show(ready["message"])


def can_show(item):
    """True if our log has everything that was in the sender's log."""
    return all(shown.get(n, 0) >= count for n, count in item["seen"].items())


def show(message):
    """Receive event: update both clocks and add the message to the log."""
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    vector.update(maximum(vector, message["vc"]))
    vector[NODE_ID] = vector.get(NODE_ID, 0) + 1
    add_to_log(message)


def add_to_log(message):
    log.append(message)
    shown[message["from"]] = shown.get(message["from"], 0) + 1


# ---------- Replicated store ----------

store = {}                                      # key -> versions [{"value": ..., "vc": ...}], all concurrent
last_counter = {}                               # key -> the last counter this node used for it


def write(key, value, context):
    with lock:
        counter = max(context.get(NODE_ID, 0), last_counter.get(key, 0)) + 1
        last_counter[key] = counter
        version = {"value": value, "vc": {**context, NODE_ID: counter}}
        add_version(key, version)
        broadcast({"type": "kv", "key": key, "version": version})


def on_kv(sender, item):
    add_version(item["key"], item["version"])


def add_version(key, new):
    """Keep only versions that no other version is after. The order of arrival does not matter."""
    versions = store.get(key, [])
    if any(covers(old["vc"], new["vc"]) for old in versions):
        return                                  # we already have this version or a later one
    store[key] = [old for old in versions if not covers(new["vc"], old["vc"])] + [new]


# ---------- HTTP ----------

HANDLERS = {"chat": on_chat, "kv": on_kv}


class Handler(BaseHTTPRequestHandler):
    timeout = 10                                # do not keep threads for connections that died in a partition

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def key(self):
        return unquote(self.path.removeprefix("/kv/"))

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                messages = list(log)
            return self.reply(200, {"messages": messages})
        if self.path.startswith("/kv/"):
            with lock:
                versions = store.get(self.key(), [])
            return self.reply(200, {"versions": versions})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        body = self.body()
        if self.path == "/say":
            say(body["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/internal":
            receive(body["from"], body["items"])
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            body = self.body()
            write(self.key(), body["value"], body.get("context") or {})
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


links = {p: Link(address) for p, address in PEERS.items()}

if __name__ == "__main__":
    Server(("0.0.0.0", 8000), Handler).serve_forever()
