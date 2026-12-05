import base64
import io
import json
import wave

import numpy as np
import paho.mqtt.client as mqtt
import sounddevice as sd

BROKER_IP = "127.0.0.1"
BROKER_PORT = 1883
TOPIC = "lab/data"
SAMPLE_RATE = 16000

_stream = None
_chunks = []


def frames_to_wav(frames: np.ndarray, sample_rate: int = SAMPLE_RATE) -> bytes:
    """Chuyen mang PCM int16 thanh du lieu WAV."""
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(sample_rate)
        wf.writeframes(frames.tobytes())
    return buf.getvalue()


def start_recording(sample_rate: int = SAMPLE_RATE) -> None:
    """Bat dau thu am cho den khi goi stop_recording()."""
    global _stream, _chunks
    if _stream is not None:
        return
    _chunks = []

    def callback(indata, frames, time_info, status):
        _chunks.append(indata.copy())

    _stream = sd.InputStream(
        samplerate=sample_rate,
        channels=1,
        dtype="int16",
        callback=callback,
    )
    _stream.start()
    print("Dang thu am...")


def stop_recording(sample_rate: int = SAMPLE_RATE) -> bytes:
    """Dung thu am va tra ve du lieu WAV."""
    global _stream
    if _stream is not None:
        _stream.stop()
        _stream.close()
        _stream = None

    frames = np.concatenate(_chunks, axis=0) if _chunks else np.zeros((0, 1), dtype="int16")
    print("Thu am xong.")
    return frames_to_wav(frames, sample_rate=sample_rate)


def encode_json(wav_bytes: bytes) -> str:
    """Ma hoa WAV bytes thanh chuoi JSON (base64)."""
    return json.dumps({
        "format": "wav",
        "sample_rate": SAMPLE_RATE,
        "size": len(wav_bytes),
        "data": base64.b64encode(wav_bytes).decode("ascii"),
    })


def send_mqtt(payload: str, broker_ip: str = BROKER_IP, port: int = BROKER_PORT, topic: str = TOPIC) -> None:
    """Gui chuoi JSON qua MQTT broker."""
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="laptop-1",
        protocol=mqtt.MQTTv311,
    )
    client.connect(broker_ip, port, keepalive=60)
    client.loop_start()
    try:
        info = client.publish(topic, payload, qos=0)
        info.wait_for_publish(timeout=5.0)
        print(f"Da gui {len(payload)} bytes -> {broker_ip}:{port} ({topic})")
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    start_recording()
    input("Dang thu am... Nhan Enter de dung: ")
    wav = stop_recording()
    msg = encode_json(wav)
    send_mqtt(msg)
