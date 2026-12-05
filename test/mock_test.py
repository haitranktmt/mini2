#!/usr/bin/env python3
"""
Closed-loop MQTT relay benchmark (Stage 4):
  mock-laptop1 (publish lab/up) -> Broker (127.0.0.1:1883)
  -> ESP32 Yolo UNO (relay lab/up -> lab/down)
  -> Broker -> mock-laptop2 (subscribe lab/down)
"""

from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
import threading
import time
import zlib
from dataclasses import dataclass, field
from typing import Dict, List, Optional

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass


def ensure_paho_mqtt():
    try:
        import paho.mqtt.client as mqtt  # type: ignore
        return mqtt
    except ImportError:
        print("[SETUP] Chua co paho-mqtt, dang tu dong cai dat...")
        subprocess.check_call([sys.executable, "-m", "pip", "install", "paho-mqtt"])
        import paho.mqtt.client as mqtt  # type: ignore
        return mqtt


mqtt = ensure_paho_mqtt()

BROKER_HOST = "127.0.0.1"
BROKER_PORT = 1883
TOPIC_UP = "lab/up"
TOPIC_DOWN = "lab/down"

PUB_CLIENT_ID = "mock-laptop1"
SUB_CLIENT_ID = "mock-laptop2"

TEST1_TIMEOUT_SEC = 5.0
TEST2_CHUNKS = 60
TEST2_INTERVAL_SEC = 0.03  # 30 ms
TEST2_TIMEOUT_AFTER_LAST_SEC = 3.0
TEST2_TARGET_PACKET_BYTES = 2048


def crc32_hex(text: str) -> str:
    return f"{zlib.crc32(text.encode('utf-8')) & 0xFFFFFFFF:08x}"


def create_client(client_id: str):
    if hasattr(mqtt, "CallbackAPIVersion"):
        return mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=client_id,
            clean_session=True,
        )
    return mqtt.Client(client_id=client_id, clean_session=True)


@dataclass
class ReceivedPacket:
    recv_time: float
    raw_bytes: int
    payload: Optional[dict]
    parse_error: Optional[str] = None


@dataclass
class TestResult:
    name: str
    sent_count: int = 0
    recv_count: int = 0
    checksum_ok_count: int = 0
    sent_bytes: int = 0
    recv_bytes: int = 0
    total_time_ms: float = 0.0
    latencies_ms: List[float] = field(default_factory=list)

    @property
    def loss_rate_pct(self) -> float:
        if self.sent_count == 0:
            return 0.0
        lost = max(0, self.sent_count - self.recv_count)
        return (lost / self.sent_count) * 100.0

    @property
    def avg_latency_ms(self) -> Optional[float]:
        if not self.latencies_ms:
            return None
        return sum(self.latencies_ms) / len(self.latencies_ms)


class ClosedLoopRunner:
    def __init__(self) -> None:
        self.pub_client = create_client(PUB_CLIENT_ID)
        self.sub_client = create_client(SUB_CLIENT_ID)

        self.pub_connected = threading.Event()
        self.sub_connected = threading.Event()
        self.sub_subscribed = threading.Event()

        self._lock = threading.Lock()
        self._active_mode: Optional[int] = None
        self._received: List[ReceivedPacket] = []
        self._recv_event = threading.Event()

        self._setup_callbacks()

    def _setup_callbacks(self) -> None:
        def on_pub_connect(client, userdata, flags, reason_code, *args):
            if str(reason_code) in ("0", "Success"):
                self.pub_connected.set()
            else:
                print(f"[ERROR] {PUB_CLIENT_ID} connect failed: {reason_code}")

        def on_sub_connect(client, userdata, flags, reason_code, *args):
            if str(reason_code) in ("0", "Success"):
                self.sub_connected.set()
                client.subscribe(TOPIC_DOWN, qos=0)
            else:
                print(f"[ERROR] {SUB_CLIENT_ID} connect failed: {reason_code}")

        def on_sub_subscribe(client, userdata, mid, *args):
            self.sub_subscribed.set()

        def on_sub_message(client, userdata, msg):
            now = time.perf_counter()
            raw = msg.payload
            parsed: Optional[dict] = None
            err: Optional[str] = None
            try:
                parsed = json.loads(raw.decode("utf-8"))
            except Exception as exc:
                err = str(exc)

            with self._lock:
                if self._active_mode is None:
                    return
                if parsed is not None and parsed.get("mode") != self._active_mode:
                    return
                self._received.append(
                    ReceivedPacket(
                        recv_time=now,
                        raw_bytes=len(raw),
                        payload=parsed,
                        parse_error=err,
                    )
                )
                self._recv_event.set()

        self.pub_client.on_connect = on_pub_connect
        self.sub_client.on_connect = on_sub_connect
        self.sub_client.on_subscribe = on_sub_subscribe
        self.sub_client.on_message = on_sub_message

    def connect(self) -> None:
        print(f"[MQTT] Ket noi toi broker dang chay san tai {BROKER_HOST}:{BROKER_PORT}...")
        self.sub_client.connect(BROKER_HOST, BROKER_PORT, keepalive=60)
        self.sub_client.loop_start()
        if not self.sub_connected.wait(timeout=5.0):
            raise RuntimeError(f"{SUB_CLIENT_ID} khong ket noi duoc toi {BROKER_HOST}:{BROKER_PORT}")
        if not self.sub_subscribed.wait(timeout=5.0):
            raise RuntimeError(f"{SUB_CLIENT_ID} khong subscribe duoc topic '{TOPIC_DOWN}'")

        self.pub_client.connect(BROKER_HOST, BROKER_PORT, keepalive=60)
        self.pub_client.loop_start()
        if not self.pub_connected.wait(timeout=5.0):
            raise RuntimeError(f"{PUB_CLIENT_ID} khong ket noi duoc toi {BROKER_HOST}:{BROKER_PORT}")

        print(f"[MQTT] {PUB_CLIENT_ID} -> publish '{TOPIC_UP}' | {SUB_CLIENT_ID} -> subscribe '{TOPIC_DOWN}' (OK)")

    def disconnect(self) -> None:
        try:
            self.pub_client.loop_stop()
            self.pub_client.disconnect()
        except Exception:
            pass
        try:
            self.sub_client.loop_stop()
            self.sub_client.disconnect()
        except Exception:
            pass

    def _begin_capture(self, mode: int) -> None:
        with self._lock:
            self._active_mode = mode
            self._received.clear()
            self._recv_event.clear()

    def _end_capture(self) -> List[ReceivedPacket]:
        with self._lock:
            self._active_mode = None
            return list(self._received)

    def run_test_1(self) -> TestResult:
        print("\n--- BAI TEST 1: Phuong an 1 (AI tai nguon - JSON van ban ~120 bytes) ---")
        text_cmd = "bat den phong khach"
        payload_obj = {
            "mode": 1,
            "msg_id": "cmd-0001",
            "text": text_cmd,
            "checksum": crc32_hex(text_cmd),
            "source": PUB_CLIENT_ID,
        }
        payload_bytes = json.dumps(payload_obj, separators=(",", ":")).encode("utf-8")

        result = TestResult(
            name="Bai test 1 (AI tai nguon)",
            sent_count=1,
            sent_bytes=len(payload_bytes),
        )

        self._begin_capture(mode=1)
        t_send = time.perf_counter()
        info = self.pub_client.publish(TOPIC_UP, payload_bytes, qos=0)
        info.wait_for_publish(timeout=2.0)

        deadline = t_send + TEST1_TIMEOUT_SEC
        while time.perf_counter() < deadline:
            with self._lock:
                if len(self._received) >= 1:
                    break
                self._recv_event.clear()
            remaining = deadline - time.perf_counter()
            if remaining > 0:
                self._recv_event.wait(timeout=min(0.1, remaining))

        packets = self._end_capture()
        result.recv_count = len(packets)
        result.recv_bytes = sum(p.raw_bytes for p in packets)

        for pkt in packets:
            rtt_ms = (pkt.recv_time - t_send) * 1000.0
            result.latencies_ms.append(rtt_ms)
            if pkt.payload is not None:
                recv_text = pkt.payload.get("text", "")
                recv_crc = pkt.payload.get("checksum")
                if isinstance(recv_text, str) and recv_crc == crc32_hex(recv_text):
                    result.checksum_ok_count += 1

        if packets:
            result.total_time_ms = (packets[-1].recv_time - t_send) * 1000.0
        else:
            result.total_time_ms = (time.perf_counter() - t_send) * 1000.0

        print(
            f"[TEST 1] Gui: {result.sent_count} goi ({result.sent_bytes} B) | "
            f"Nhan: {result.recv_count} goi ({result.recv_bytes} B) | "
            f"Checksum OK: {result.checksum_ok_count}/{result.recv_count} | "
            f"RTT: {result.avg_latency_ms:.2f} ms"
            if result.avg_latency_ms is not None
            else f"[TEST 1] Gui: {result.sent_count} goi ({result.sent_bytes} B) | Nhan: 0 goi (TIMEOUT)"
        )
        return result

    def _build_audio_chunk_packet(self, seq_num: int, total_chunks: int) -> bytes:
        # Calculate exact base64 length so serialized JSON is ~2048 bytes.
        template = {
            "mode": 2,
            "seq_num": seq_num,
            "total_chunks": total_chunks,
            "checksum": "00000000",
            "data": "",
        }
        overhead = len(json.dumps(template, separators=(",", ":")).encode("utf-8"))
        target_b64_len = max(4, TEST2_TARGET_PACKET_BYTES - overhead)
        raw_audio_len = (target_b64_len // 4) * 3
        b64_data = base64.b64encode(os.urandom(raw_audio_len)).decode("ascii")

        packet = {
            "mode": 2,
            "seq_num": seq_num,
            "total_chunks": total_chunks,
            "checksum": crc32_hex(b64_data),
            "data": b64_data,
        }
        return json.dumps(packet, separators=(",", ":")).encode("utf-8")

    def run_test_2(self) -> TestResult:
        print(
            f"\n--- BAI TEST 2: Phuong an 2 (Audio phan doan - {TEST2_CHUNKS} goi x ~{TEST2_TARGET_PACKET_BYTES} B, "
            f"gian cach {int(TEST2_INTERVAL_SEC * 1000)} ms) ---"
        )
        packets_to_send = [
            self._build_audio_chunk_packet(seq, TEST2_CHUNKS)
            for seq in range(TEST2_CHUNKS)
        ]

        result = TestResult(
            name="Bai test 2 (Audio phan doan)",
            sent_count=TEST2_CHUNKS,
            sent_bytes=sum(len(p) for p in packets_to_send),
        )

        send_times: Dict[int, float] = {}
        self._begin_capture(mode=2)

        t_start = time.perf_counter()
        for seq, payload_bytes in enumerate(packets_to_send):
            send_times[seq] = time.perf_counter()
            self.pub_client.publish(TOPIC_UP, payload_bytes, qos=0)
            if seq < TEST2_CHUNKS - 1:
                time.sleep(TEST2_INTERVAL_SEC)

        t_last_sent = time.perf_counter()
        deadline = t_last_sent + TEST2_TIMEOUT_AFTER_LAST_SEC

        while time.perf_counter() < deadline:
            with self._lock:
                if len(self._received) >= TEST2_CHUNKS:
                    break
                self._recv_event.clear()
            remaining = deadline - time.perf_counter()
            if remaining > 0:
                self._recv_event.wait(timeout=min(0.1, remaining))

        packets = self._end_capture()
        seen_seqs = set()
        for pkt in packets:
            result.recv_bytes += pkt.raw_bytes
            if pkt.payload is None:
                continue
            seq = pkt.payload.get("seq_num")
            data_str = pkt.payload.get("data")
            recv_crc = pkt.payload.get("checksum")

            if isinstance(seq, int) and seq in send_times and seq not in seen_seqs:
                seen_seqs.add(seq)
                result.latencies_ms.append((pkt.recv_time - send_times[seq]) * 1000.0)

            if isinstance(data_str, str) and recv_crc == crc32_hex(data_str):
                result.checksum_ok_count += 1

        result.recv_count = len(packets)
        if packets:
            result.total_time_ms = (packets[-1].recv_time - t_start) * 1000.0
        else:
            result.total_time_ms = (time.perf_counter() - t_start) * 1000.0

        avg_str = f"{result.avg_latency_ms:.2f} ms" if result.avg_latency_ms is not None else "N/A"
        print(
            f"[TEST 2] Gui: {result.sent_count} goi ({result.sent_bytes} B) | "
            f"Nhan: {result.recv_count} goi ({result.recv_bytes} B) | "
            f"Checksum OK: {result.checksum_ok_count}/{result.recv_count} | "
            f"Mat goi: {result.loss_rate_pct:.2f}% | "
            f"Tong TG: {result.total_time_ms:.2f} ms | "
            f"Do tre TB: {avg_str}"
        )
        return result


def print_summary_table(r1: TestResult, r2: TestResult) -> None:
    def fmt_opt_ms(val: Optional[float]) -> str:
        return f"{val:.2f} ms" if val is not None else "N/A"

    rows = [
        ("So goi gui / nhan", f"{r1.sent_count} / {r1.recv_count}", f"{r2.sent_count} / {r2.recv_count}"),
        ("So goi khop checksum (CRC32)", f"{r1.checksum_ok_count} / {r1.recv_count}", f"{r2.checksum_ok_count} / {r2.recv_count}"),
        ("Ti le mat goi (%)", f"{r1.loss_rate_pct:.2f}%", f"{r2.loss_rate_pct:.2f}%"),
        ("Tong dung luong gui (bytes)", f"{r1.sent_bytes:,}", f"{r2.sent_bytes:,}"),
        ("Tong dung luong nhan (bytes)", f"{r1.recv_bytes:,}", f"{r2.recv_bytes:,}"),
        ("Tong thoi gian hoan thanh (ms)", f"{r1.total_time_ms:.2f} ms", f"{r2.total_time_ms:.2f} ms"),
        ("Do tre trung binh / goi (ms)", fmt_opt_ms(r1.avg_latency_ms), fmt_opt_ms(r2.avg_latency_ms)),
    ]

    headers = ("Chi so", "Bai test 1 (AI tai nguon)", "Bai test 2 (Audio phan doan)")
    col_widths = [
        max(len(headers[i]), *(len(row[i]) for row in rows))
        for i in range(3)
    ]

    sep = "+" + "+".join("-" * (w + 2) for w in col_widths) + "+"

    def fmt_row(cols) -> str:
        return (
            "| "
            + cols[0].ljust(col_widths[0])
            + " | "
            + cols[1].rjust(col_widths[1])
            + " | "
            + cols[2].rjust(col_widths[2])
            + " |"
        )

    print("\n=== BANG TONG KET SO SANH (KHEP KIN QUA ESP32 RELAY) ===")
    print(sep)
    print(
        "| "
        + headers[0].ljust(col_widths[0])
        + " | "
        + headers[1].center(col_widths[1])
        + " | "
        + headers[2].center(col_widths[2])
        + " |"
    )
    print(sep)
    for row in rows:
        print(fmt_row(row))
    print(sep)


def main() -> int:
    runner = ClosedLoopRunner()
    try:
        runner.connect()
        time.sleep(0.2)
        res1 = runner.run_test_1()
        time.sleep(0.5)
        res2 = runner.run_test_2()
        print_summary_table(res1, res2)
        return 0
    except Exception as exc:
        print(f"[ERROR] {exc}")
        return 1
    finally:
        runner.disconnect()


if __name__ == "__main__":
    sys.exit(main())
