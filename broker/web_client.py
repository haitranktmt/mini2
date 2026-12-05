import json
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

BROKER_DIR = Path(__file__).resolve().parent
if str(BROKER_DIR) not in sys.path:
    sys.path.insert(0, str(BROKER_DIR))

from client import (  # noqa: E402
    BROKER_IP,
    TOPIC,
    encode_json,
    send_mqtt,
    start_recording,
    stop_recording,
)

HTML_FILE = BROKER_DIR / "client.html"
last_wav = None


class Handler(BaseHTTPRequestHandler):
    def reply_json(self, code: int, data: dict) -> None:
        body = json.dumps(data).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        path = self.path.split("?", 1)[0]
        if path == "/":
            html = HTML_FILE.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            self.wfile.write(html)
        elif path == "/audio.wav" and last_wav:
            self.send_response(200)
            self.send_header("Content-Type", "audio/wav")
            self.send_header("Content-Length", str(len(last_wav)))
            self.end_headers()
            self.wfile.write(last_wav)
        else:
            self.reply_json(404, {"error": "Not found"})

    def do_POST(self) -> None:
        global last_wav
        length = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(length) or b"{}")

        if self.path == "/start":
            try:
                start_recording()
                self.reply_json(200, {"status": "recording"})
            except Exception as e:
                self.reply_json(500, {"error": str(e)})
        elif self.path == "/stop":
            try:
                last_wav = stop_recording()
                self.reply_json(200, {"size": len(last_wav)})
            except Exception as e:
                self.reply_json(500, {"error": str(e)})
        elif self.path == "/send":
            if not last_wav:
                self.reply_json(400, {"error": "Chua thu am"})
                return
            try:
                broker = body.get("broker", BROKER_IP)
                topic = body.get("topic", TOPIC)
                payload = encode_json(last_wav)
                send_mqtt(payload, broker_ip=broker, topic=topic)
                self.reply_json(200, {"size": len(payload)})
            except Exception as e:
                self.reply_json(500, {"error": str(e)})
        else:
            self.reply_json(404, {"error": "Not found"})


if __name__ == "__main__":
    print("Web client: http://127.0.0.1:8000")
    HTTPServer(("127.0.0.1", 8000), Handler).serve_forever()
