#!/usr/bin/env python3
"""
Pure-Python MQTT 3.1.1 Broker using asyncio (zero external dependencies).

Listens on 0.0.0.0:1883 and supports:
- Variable Length Integer encoding/decoding (multi-KB payloads up to 256 MB)
- CONNECT / CONNACK
- SUBSCRIBE / SUBACK (with '+' and '#' wildcard matching)
- UNSUBSCRIBE / UNSUBACK
- PUBLISH (QoS 0 and QoS 1) / PUBACK
- PINGREQ / PINGRESP
- DISCONNECT
"""

import asyncio
import struct
from datetime import datetime
from typing import Dict, Optional, Tuple


# MQTT 3.1.1 Control Packet Types
CONNECT = 1
CONNACK = 2
PUBLISH = 3
PUBACK = 4
SUBSCRIBE = 8
SUBACK = 9
UNSUBSCRIBE = 10
UNSUBACK = 11
PINGREQ = 12
PINGRESP = 13
DISCONNECT = 14


def log_event(client_ip: str, action: str, topic: str = "-", payload_size: int = 0, detail: str = "") -> None:
    """Print structured broker log with timestamp, client IP, action, topic, and payload size."""
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    suffix = f" | {detail}" if detail else ""
    print(
        f"[{now}] {client_ip:<15} | {action:<5} | topic={topic} | payload={payload_size} bytes{suffix}",
        flush=True,
    )


def encode_remaining_length(length: int) -> bytes:
    """Encode an integer (0..268435455) into MQTT Variable Length Integer bytes."""
    if length < 0 or length > 268_435_455:
        raise ValueError(f"Remaining Length out of MQTT 3.1.1 range: {length}")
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


async def decode_remaining_length(reader: asyncio.StreamReader) -> int:
    """Decode an MQTT Variable Length Integer (1 to 4 bytes) from StreamReader."""
    multiplier = 1
    value = 0
    for _ in range(4):
        raw = await reader.readexactly(1)
        encoded_byte = raw[0]
        value += (encoded_byte & 0x7F) * multiplier
        if (encoded_byte & 0x80) == 0:
            return value
        multiplier *= 128
    raise ValueError("Malformed Remaining Length: exceeds 4 bytes")


def decode_utf8_string(data: bytes, offset: int) -> Tuple[str, int]:
    """Decode a 2-byte length-prefixed UTF-8 string from data starting at offset."""
    if offset + 2 > len(data):
        raise ValueError("Truncated UTF-8 string length")
    (str_len,) = struct.unpack_from("!H", data, offset)
    offset += 2
    if offset + str_len > len(data):
        raise ValueError("Truncated UTF-8 string payload")
    text = data[offset : offset + str_len].decode("utf-8")
    return text, offset + str_len


def encode_utf8_string(text: str) -> bytes:
    """Encode a string as 2-byte big-endian length + UTF-8 bytes."""
    encoded = text.encode("utf-8")
    return struct.pack("!H", len(encoded)) + encoded


def topic_matches(topic_filter: str, topic_name: str) -> bool:
    """Match an MQTT topic name against a subscription filter supporting '+' and '#'."""
    if topic_filter == topic_name:
        return True

    filter_levels = topic_filter.split("/")
    topic_levels = topic_name.split("/")

    # MQTT 3.1.1: filters starting with '+' or '#' must not match topics starting with '$'
    if topic_name.startswith("$") and (filter_levels[0] in ("+", "#")):
        return False

    f_idx = 0
    t_idx = 0
    while f_idx < len(filter_levels) and t_idx < len(topic_levels):
        f_level = filter_levels[f_idx]
        if f_level == "#":
            return f_idx == len(filter_levels) - 1
        if f_level != "+" and f_level != topic_levels[t_idx]:
            return False
        f_idx += 1
        t_idx += 1

    if f_idx == len(filter_levels) and t_idx == len(topic_levels):
        return True
    if f_idx == len(filter_levels) - 1 and filter_levels[f_idx] == "#":
        return True
    return False


class ClientSession:
    """Represents a connected MQTT client session."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, client_ip: str) -> None:
        self.reader = reader
        self.writer = writer
        self.client_ip = client_ip
        self.client_id: str = ""
        self.keep_alive: int = 60
        self.subscriptions: Dict[str, int] = {}
        self.connected: bool = False
        self._next_packet_id: int = 1
        self._write_lock = asyncio.Lock()

    def next_packet_id(self) -> int:
        pid = self._next_packet_id
        self._next_packet_id = 1 if self._next_packet_id >= 65535 else self._next_packet_id + 1
        return pid

    async def send_packet(self, packet_type: int, flags: int, body: bytes) -> None:
        fixed_header = bytes([(packet_type << 4) | (flags & 0x0F)]) + encode_remaining_length(len(body))
        async with self._write_lock:
            self.writer.write(fixed_header + body)
            await self.writer.drain()

    async def close(self) -> None:
        if not self.writer.is_closing():
            self.writer.close()
            try:
                await self.writer.wait_closed()
            except Exception:
                pass


class MQTTBroker:
    """Asyncio MQTT 3.1.1 Broker."""

    def __init__(self, host: str = "0.0.0.0", port: int = 1883) -> None:
        self.host = host
        self.port = port
        self.clients: Dict[str, ClientSession] = {}

    async def start(self) -> None:
        server = await asyncio.start_server(self.handle_client, self.host, self.port)
        addrs = ", ".join(str(sock.getsockname()) for sock in (server.sockets or []))
        print(f"MQTT 3.1.1 Broker listening on {addrs}", flush=True)
        async with server:
            await server.serve_forever()

    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        client_ip = peer[0] if peer else "unknown"
        session = ClientSession(reader, writer, client_ip)
        disconnected_logged = False

        try:
            while True:
                try:
                    header_byte = await reader.readexactly(1)
                except asyncio.IncompleteReadError:
                    break

                byte1 = header_byte[0]
                packet_type = (byte1 >> 4) & 0x0F
                flags = byte1 & 0x0F

                remaining_length = await decode_remaining_length(reader)
                payload = await reader.readexactly(remaining_length) if remaining_length > 0 else b""

                if not session.connected:
                    if packet_type != CONNECT:
                        break
                    ok = await self._handle_connect(session, payload)
                    if not ok:
                        break
                    continue

                if packet_type == PUBLISH:
                    await self._handle_publish(session, flags, payload)
                elif packet_type == PUBACK:
                    # Acknowledge receipt of QoS 1 delivery to subscriber
                    pass
                elif packet_type == SUBSCRIBE:
                    await self._handle_subscribe(session, flags, payload)
                elif packet_type == UNSUBSCRIBE:
                    await self._handle_unsubscribe(session, flags, payload)
                elif packet_type == PINGREQ:
                    await session.send_packet(PINGRESP, 0, b"")
                elif packet_type == DISCONNECT:
                    log_event(session.client_ip, "DISC", "-", 0, f"client_id={session.client_id} (clean)")
                    disconnected_logged = True
                    break
                elif packet_type == CONNECT:
                    # Protocol violation: second CONNECT packet
                    break
        except (ConnectionResetError, BrokenPipeError, asyncio.IncompleteReadError):
            pass
        except Exception as exc:
            log_event(session.client_ip, "ERR", "-", 0, f"{type(exc).__name__}: {exc}")
        finally:
            if session.client_id and self.clients.get(session.client_id) is session:
                del self.clients[session.client_id]
            if session.connected and not disconnected_logged:
                log_event(session.client_ip, "DISC", "-", 0, f"client_id={session.client_id} (closed)")
            await session.close()

    async def _handle_connect(self, session: ClientSession, payload: bytes) -> bool:
        offset = 0
        proto_name, offset = decode_utf8_string(payload, offset)
        if offset + 4 > len(payload):
            return False
        proto_level = payload[offset]
        connect_flags = payload[offset + 1]
        (keep_alive,) = struct.unpack_from("!H", payload, offset + 2)
        offset += 4

        # Validate MQTT 3.1.1 (Protocol Name = "MQTT", Protocol Level = 4)
        if proto_name != "MQTT" or proto_level != 4:
            await session.send_packet(CONNACK, 0, b"\x00\x01")  # Unacceptable protocol version
            return False

        client_id, offset = decode_utf8_string(payload, offset)
        if not client_id:
            client_id = f"anon-{session.client_ip}-{id(session)}"

        # Skip optional Will / Username / Password fields if present
        will_flag = (connect_flags >> 2) & 1
        if will_flag:
            _, offset = decode_utf8_string(payload, offset)  # will topic
            _, offset = decode_utf8_string(payload, offset)  # will message
        if (connect_flags >> 7) & 1:  # username
            _, offset = decode_utf8_string(payload, offset)
        if (connect_flags >> 6) & 1:  # password
            _, offset = decode_utf8_string(payload, offset)

        # Disconnect any existing session with the same ClientId
        existing = self.clients.get(client_id)
        if existing is not None and existing is not session:
            await existing.close()

        session.client_id = client_id
        session.keep_alive = keep_alive
        session.connected = True
        self.clients[client_id] = session

        # CONNACK: Session Present = 0, Return Code = 0 (Accepted)
        await session.send_packet(CONNACK, 0, b"\x00\x00")
        log_event(session.client_ip, "CONN", "-", 0, f"client_id={client_id}, keep_alive={keep_alive}s")
        return True

    async def _handle_subscribe(self, session: ClientSession, flags: int, payload: bytes) -> None:
        if flags != 0x02 or len(payload) < 2:
            raise ValueError("Invalid SUBSCRIBE packet")

        (packet_id,) = struct.unpack_from("!H", payload, 0)
        offset = 2
        return_codes = bytearray()

        while offset < len(payload):
            topic_filter, offset = decode_utf8_string(payload, offset)
            if offset >= len(payload):
                raise ValueError("Missing QoS byte in SUBSCRIBE")
            req_qos = payload[offset]
            offset += 1

            # Broker supports QoS 0 and QoS 1
            granted_qos = min(req_qos, 1) if req_qos in (0, 1, 2) else 0x80
            if granted_qos != 0x80:
                session.subscriptions[topic_filter] = granted_qos
            return_codes.append(granted_qos)
            log_event(session.client_ip, "SUB", topic_filter, 0, f"qos={granted_qos}, client_id={session.client_id}")

        body = struct.pack("!H", packet_id) + bytes(return_codes)
        await session.send_packet(SUBACK, 0, body)

    async def _handle_unsubscribe(self, session: ClientSession, flags: int, payload: bytes) -> None:
        if flags != 0x02 or len(payload) < 2:
            raise ValueError("Invalid UNSUBSCRIBE packet")

        (packet_id,) = struct.unpack_from("!H", payload, 0)
        offset = 2

        while offset < len(payload):
            topic_filter, offset = decode_utf8_string(payload, offset)
            session.subscriptions.pop(topic_filter, None)
            log_event(session.client_ip, "UNSUB", topic_filter, 0, f"client_id={session.client_id}")

        await session.send_packet(UNSUBACK, 0, struct.pack("!H", packet_id))

    async def _handle_publish(self, session: ClientSession, flags: int, payload: bytes) -> None:
        qos = (flags >> 1) & 0x03
        if qos > 1:
            # QoS 2 not required; drop or downgrade
            return

        offset = 0
        topic_name, offset = decode_utf8_string(payload, offset)

        packet_id: Optional[int] = None
        if qos == 1:
            if offset + 2 > len(payload):
                raise ValueError("Missing Packet Identifier in QoS 1 PUBLISH")
            (packet_id,) = struct.unpack_from("!H", payload, offset)
            offset += 2

        message_payload = payload[offset:]
        log_event(
            session.client_ip,
            "PUB",
            topic_name,
            len(message_payload),
            f"qos={qos}, client_id={session.client_id}",
        )

        # Send PUBACK to publisher for QoS 1
        if qos == 1 and packet_id is not None:
            await session.send_packet(PUBACK, 0, struct.pack("!H", packet_id))

        # Deliver to all matching subscribers
        encoded_topic = encode_utf8_string(topic_name)
        for subscriber in list(self.clients.values()):
            matched_qos = -1
            for topic_filter, sub_qos in subscriber.subscriptions.items():
                if topic_matches(topic_filter, topic_name):
                    matched_qos = max(matched_qos, sub_qos)

            if matched_qos < 0:
                continue

            deliver_qos = min(qos, matched_qos)
            deliver_flags = deliver_qos << 1
            if deliver_qos == 1:
                deliver_pid = subscriber.next_packet_id()
                deliver_body = encoded_topic + struct.pack("!H", deliver_pid) + message_payload
            else:
                deliver_body = encoded_topic + message_payload

            try:
                await subscriber.send_packet(PUBLISH, deliver_flags, deliver_body)
            except Exception:
                pass


async def main() -> None:
    broker = MQTTBroker(host="0.0.0.0", port=1883)
    await broker.start()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nMQTT Broker stopped.", flush=True)
