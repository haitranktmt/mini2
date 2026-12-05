import base64
import io
import json
import sys
import threading
import unittest
import urllib.error
import urllib.request
import wave
from http.server import HTTPServer
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np

BROKER_DIR = Path(__file__).resolve().parent.parent / "broker"
if str(BROKER_DIR) not in sys.path:
    sys.path.insert(0, str(BROKER_DIR))

import client  # noqa: E402
import web_client  # noqa: E402


def dummy_wav() -> bytes:
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(16000)
        wf.writeframes(np.zeros(160, dtype=np.int16).tobytes())
    return buf.getvalue()


class TestClient(unittest.TestCase):
    def test_record_audio_valid_wav(self) -> None:
        samples = np.arange(1600, dtype=np.int16).reshape(-1, 1)
        with patch.object(client.sd, "rec", return_value=samples), patch.object(client.sd, "wait"):
            wav_bytes = client.record_audio(duration=0.1, sample_rate=16000)

        with wave.open(io.BytesIO(wav_bytes), "rb") as wf:
            self.assertEqual(wf.getnchannels(), 1)
            self.assertEqual(wf.getsampwidth(), 2)
            self.assertEqual(wf.getframerate(), 16000)
            self.assertEqual(wf.readframes(1600), samples.tobytes())

    def test_encode_json_roundtrip(self) -> None:
        wav_bytes = dummy_wav()
        obj = json.loads(client.encode_json(wav_bytes))
        self.assertEqual(obj["format"], "wav")
        self.assertEqual(obj["sample_rate"], 16000)
        self.assertEqual(obj["size"], len(wav_bytes))
        self.assertEqual(base64.b64decode(obj["data"]), wav_bytes)

    def test_send_mqtt(self) -> None:
        mock_mqtt = MagicMock()
        with patch.object(client.mqtt, "Client", return_value=mock_mqtt):
            client.send_mqtt('{"ok":1}', broker_ip="192.168.1.5", port=1883, topic="lab/data")

        mock_mqtt.connect.assert_called_once_with("192.168.1.5", 1883, keepalive=60)
        mock_mqtt.publish.assert_called_once_with("lab/data", '{"ok":1}', qos=0)
        mock_mqtt.loop_stop.assert_called_once()
        mock_mqtt.disconnect.assert_called_once()


class TestWebClient(unittest.TestCase):
    def setUp(self) -> None:
        web_client.last_wav = None
        self.srv = HTTPServer(("127.0.0.1", 0), web_client.Handler)
        self.port = self.srv.server_address[1]
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def tearDown(self) -> None:
        self.srv.shutdown()
        self.srv.server_close()

    def req(self, method: str, path: str, body: dict | None = None):
        data = json.dumps(body).encode("utf-8") if body is not None else None
        r = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", data=data, method=method)
        try:
            with urllib.request.urlopen(r, timeout=5) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()

    def test_get_index_and_empty_audio(self) -> None:
        code, html = self.req("GET", "/")
        self.assertEqual(code, 200)
        self.assertIn("Thu âm", html.decode("utf-8"))

        code_audio, _ = self.req("GET", "/audio.wav")
        self.assertEqual(code_audio, 404)

    def test_record_play_send_flow(self) -> None:
        wav_bytes = dummy_wav()
        with patch.object(web_client, "record_audio", return_value=wav_bytes):
            code, raw = self.req("POST", "/record", {"duration": 5})
        self.assertEqual(code, 200)
        self.assertEqual(json.loads(raw)["size"], len(wav_bytes))

        code_wav, got_wav = self.req("GET", "/audio.wav")
        self.assertEqual(code_wav, 200)
        self.assertEqual(got_wav, wav_bytes)

        with patch.object(web_client, "send_mqtt") as mock_send:
            code_send, _ = self.req("POST", "/send", {"broker": "192.168.1.5", "topic": "lab/data"})
        self.assertEqual(code_send, 200)
        mock_send.assert_called_once()
        self.assertEqual(mock_send.call_args.kwargs["broker_ip"], "192.168.1.5")


if __name__ == "__main__":
    unittest.main()
