#!/usr/bin/env python3
"""
Local test script for broker/mqtt_broker.py using pure Python sockets (127.0.0.1:1883).

Tests:
- Test 1: Send and receive a short message (~50 bytes, QoS 0).
- Test 2: Send and receive a long message (~2500 bytes, QoS 1) to verify
          Variable Length Integer (multi-byte Remaining Length) and PUBACK.
- Also verifies PINGREQ/PINGRESP, UNSUBSCRIBE/UNSUBACK, and DISCONNECT.
"""

import socket
import struct
import sys
from typing import Tuple


HOST = "127.0.0.1"
PORT = 1883


def encode_remaining_length(length: int) -> bytes:
    encoded = bytearray()
    while True:
        digit = length % 128
        length //= 128
        if length > 0:
            digit |= 0x80
        encoded.append(digit)
        if length == 0:
            break
    return bytes(encoded)


def recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("Socket closed prematurely")
        buf.extend(chunk)
    return bytes(buf)


def recv_packet(sock: socket.socket) -> Tuple[int, int, bytes]:
    first = recv_exact(sock, 1)[0]
    packet_type = (first >> 4) & 0x0F
    flags = first & 0x0F

    multiplier = 1
    remaining_length = 0
    for _ in range(4):
        b = recv_exact(sock, 1)[0]
        remaining_length += (b & 0x7F) * multiplier
        if (b & 0x80) == 0:
            break
        multiplier *= 128

    body = recv_exact(sock, remaining_length) if remaining_length > 0 else b""
    return packet_type, flags, body


def encode_utf8(s: str) -> bytes:
    raw = s.encode("utf-8")
    return struct.pack("!H", len(raw)) + raw


def build_packet(packet_type: int, flags: int, body: bytes) -> bytes:
    return bytes([(packet_type << 4) | (flags & 0x0F)]) + encode_remaining_length(len(body)) + body


def mqtt_connect(client_id: str) -> socket.socket:
    sock = socket.create_connection((HOST, PORT), timeout=5.0)
    # Protocol Name "MQTT", Level 4 (3.1.1), Clean Session (0x02), Keep Alive 60s
    var_header = encode_utf8("MQTT") + bytes([4, 0x02]) + struct.pack("!H", 60)
    payload = encode_utf8(client_id)
    sock.sendall(build_packet(1, 0, var_header + payload))

    ptype, _, body = recv_packet(sock)
    assert ptype == 2 and body == b"\x00\x00", f"CONNACK failed: type={ptype}, body={body!r}"
    return sock


def mqtt_subscribe(sock: socket.socket, packet_id: int, topic: str, qos: int = 1) -> None:
    body = struct.pack("!H", packet_id) + encode_utf8(topic) + bytes([qos])
    sock.sendall(build_packet(8, 0x02, body))

    ptype, _, resp = recv_packet(sock)
    assert ptype == 9 and resp[:2] == struct.pack("!H", packet_id), f"SUBACK failed: type={ptype}, resp={resp!r}"
    assert resp[2] in (0, 1), f"Subscription rejected: rc={resp[2]}"


def mqtt_unsubscribe(sock: socket.socket, packet_id: int, topic: str) -> None:
    body = struct.pack("!H", packet_id) + encode_utf8(topic)
    sock.sendall(build_packet(10, 0x02, body))

    ptype, _, resp = recv_packet(sock)
    assert ptype == 11 and resp == struct.pack("!H", packet_id), f"UNSUBACK failed: type={ptype}, resp={resp!r}"


def mqtt_publish(sock: socket.socket, topic: str, payload: bytes, qos: int = 0, packet_id: int = 1) -> None:
    body = encode_utf8(topic)
    if qos == 1:
        body += struct.pack("!H", packet_id)
    body += payload
    sock.sendall(build_packet(3, qos << 1, body))

    if qos == 1:
        ptype, _, resp = recv_packet(sock)
        assert ptype == 4 and resp == struct.pack("!H", packet_id), f"PUBACK failed: type={ptype}, resp={resp!r}"


def mqtt_recv_publish(sock: socket.socket) -> Tuple[str, int, bytes]:
    ptype, flags, body = recv_packet(sock)
    assert ptype == 3, f"Expected PUBLISH (3), got {ptype}"
    qos = (flags >> 1) & 0x03

    (topic_len,) = struct.unpack_from("!H", body, 0)
    offset = 2
    topic = body[offset : offset + topic_len].decode("utf-8")
    offset += topic_len

    if qos == 1:
        (pid,) = struct.unpack_from("!H", body, offset)
        offset += 2
        # Send PUBACK back to broker
        sock.sendall(build_packet(4, 0, struct.pack("!H", pid)))

    return topic, qos, body[offset:]


def mqtt_ping(sock: socket.socket) -> None:
    sock.sendall(build_packet(12, 0, b""))
    ptype, _, body = recv_packet(sock)
    assert ptype == 13 and body == b"", f"PINGRESP failed: type={ptype}, body={body!r}"


def mqtt_disconnect(sock: socket.socket) -> None:
    sock.sendall(build_packet(14, 0, b""))
    sock.close()


def main() -> int:
    sub = mqtt_connect("test-subscriber")
    pub = mqtt_connect("test-publisher")

    try:
        topic = "test/nhom_b/data"
        mqtt_subscribe(sub, packet_id=1, topic=topic, qos=1)
        mqtt_ping(pub)

        # Test 1: Short message (~50 bytes, QoS 0)
        short_msg = b"Hello MQTT 3.1.1! Short test message (~50 bytes!!)"
        assert len(short_msg) == 50
        mqtt_publish(pub, topic, short_msg, qos=0)
        recv_topic, recv_qos, recv_payload = mqtt_recv_publish(sub)
        assert recv_topic == topic, f"Topic mismatch: {recv_topic}"
        assert recv_qos == 0, f"QoS mismatch: {recv_qos}"
        assert recv_payload == short_msg, "Short payload mismatch!"
        print(f"[PASS] Test 1 (Short message): sent={len(short_msg)} bytes, received={len(recv_payload)} bytes, qos={recv_qos}")

        # Test 2: Long message (~2500 bytes, QoS 1 -> multi-byte Variable Length Integer)
        long_msg = (b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmn" * 50)  # 50 * 50 = 2500 bytes
        assert len(long_msg) == 2500
        mqtt_publish(pub, topic, long_msg, qos=1, packet_id=42)
        recv_topic, recv_qos, recv_payload = mqtt_recv_publish(sub)
        assert recv_topic == topic, f"Topic mismatch: {recv_topic}"
        assert recv_qos == 1, f"QoS mismatch: {recv_qos}"
        assert recv_payload == long_msg, "Long payload mismatch!"
        print(f"[PASS] Test 2 (Long message) : sent={len(long_msg)} bytes, received={len(recv_payload)} bytes, qos={recv_qos}")

        # Verify UNSUBSCRIBE & DISCONNECT
        mqtt_unsubscribe(sub, packet_id=2, topic=topic)
        print("[PASS] PINGREQ/PINGRESP, UNSUBSCRIBE/UNSUBACK, and QoS 1 PUBACK verified.")
        return 0
    finally:
        mqtt_disconnect(pub)
        mqtt_disconnect(sub)


if __name__ == "__main__":
    sys.exit(main())
