import base64
import io
import json
import wave

import paho.mqtt.client as mqtt
import sounddevice as sd

BROKER_IP = "127.0.0.1"
BROKER_PORT = 1883
TOPIC = "lab/data"
SAMPLE_RATE = 16000
DURATION = 5


def record_audio(duration: float = DURATION, sample_rate: int = SAMPLE_RATE) -> bytes:
    """Thu am mono 16-bit PCM va tra ve du lieu WAV."""
    print(f"Dang thu am {duration}s...")
    audio = sd.rec(int(duration * sample_rate), samplerate=sample_rate, channels=1, dtype="int16")
    sd.wait()
    print("Thu am xong.")

    buf = io.BytesIO()
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(sample_rate)
        wf.writeframes(audio.tobytes())
    return buf.getvalue()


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
    wav = record_audio()
    msg = encode_json(wav)
    send_mqtt(msg)
