"""Deterministic streaming model for isolated Compose acceptance only."""
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Lock
from time import sleep


interrupted = set()
lock = Lock()


class Model(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.send_response(200 if self.path == "/health" else 404)
        self.end_headers()

    def chunk(self, delta, reason=None):
        self.event({"choices": [{"index": 0, "delta": delta, "finish_reason": reason}]})

    def event(self, value):
        self.wfile.write(("data: " + json.dumps(value) + "\n\n").encode())

    def do_POST(self):
        if self.path != "/v1/chat/completions":
            return self.send_error(404)
        messages = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["messages"]
        last = messages[-1]
        prompt = last["content"]
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        if last["role"] == "tool":
            values = [str(json.loads(item["content"])["data"]) for item in messages[-2:]]
            self.chunk({"content": "Results: "})
            sleep(0.4)
            self.chunk({"content": ", ".join(values)}, "stop")
        elif prompt.startswith("calculate"):
            calls = [
                {"index": i, "id": f"sum-{i}", "type": "function",
                 "function": {"name": "add", "arguments": json.dumps({"a": a, "b": b})}}
                for i, (a, b) in enumerate(((2, 3), (10, 20)))
            ]
            self.chunk({"content": "Calculating..."})
            sleep(0.5)
            self.chunk({"tool_calls": calls}, "tool_calls")
        else:
            if prompt.startswith("interrupted"):
                key = sha256(prompt.encode()).digest()
                with lock:
                    if key not in interrupted:
                        interrupted.add(key)
                        self.chunk({"content": "Partial"})
                        return
            self.chunk({"content": "Echo: "})
            sleep(6 if prompt.startswith("slow") else 0.4)
            self.chunk({"content": prompt}, "stop")
        self.event({"choices": [], "usage": {
            "prompt_tokens": 10, "completion_tokens": 4, "total_tokens": 14,
        }})
        self.wfile.write(b"data: [DONE]\n\n")


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 9000), Model).serve_forever()
