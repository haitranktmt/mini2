
// ==========================================
// MQTT CONFIGURATION
// ==========================================

const BROKER_URL = "ws://localhost:9001";
const TOPIC_RESULT = "lab/result";

const connection = document.getElementById("connection");
const brokerInfo = document.getElementById("brokerInfo");
const connectionInfo = document.getElementById("connectionInfo");

const recognizedText = document.getElementById("recognizedText");
const audioPlayer = document.getElementById("audioPlayer");
const audioInfo = document.getElementById("audioInfo");

const history = document.getElementById("history");
const logs = document.getElementById("logs");
const testButton = document.getElementById("testButton");

// ==========================================
// LOG AND HISTORY
// ==========================================

function addLog(message) {
    const item = document.createElement("div");
    item.className = "log-item";

    item.textContent =
        new Date().toLocaleTimeString() + " - " + message;

    logs.prepend(item);
}

function addHistory(message) {
    const item = document.createElement("div");
    item.className = "history-item";
    item.textContent = message;

    const empty = history.querySelector(".empty-state");
    if (empty) empty.remove();

    history.prepend(item);
}

// ==========================================
// PROCESS RESULT
// Dùng chung cho MQTT thật và dữ liệu thử
// ==========================================

function processResult(data, source = "MQTT") {
    if (
        !data.msg_id ||
        typeof data.text !== "string" ||
        typeof data.audio_b64 !== "string"
    ) {
        throw new Error("Invalid JSON payload");
    }

    if (data.audio_format !== "wav") {
        throw new Error("Unsupported audio format");
    }

    if (!data.audio_b64.trim()) {
        throw new Error("Audio data is empty");
    }

    // Hiển thị văn bản
    recognizedText.textContent = data.text;
    speakText(data.text);

    // Thời gian xử lý
    const inferenceTime = Number(data.inference_ms);

    const timeText = Number.isFinite(inferenceTime)
        ? inferenceTime.toFixed(1) + " ms"
        : "Unavailable";

    // Phát âm thanh WAV
    audioPlayer.src =
        "data:audio/wav;base64," + data.audio_b64;

    audioPlayer.load();

    audioInfo.textContent =
        "Message: " + data.msg_id +
        " | Processing: " + timeText;

    // Lưu lịch sử
    addHistory(
        "[" + source + "] " +
        data.msg_id + " | " +
        data.text + " | " +
        timeText
    );

    addLog("Received result: " + data.msg_id);
    addLog("Text displayed successfully");
    addLog("WAV audio loaded successfully");
}

// ==========================================
// GENERATE TEST WAV
// Tạo âm thanh mẫu ngay trên trình duyệt
// ==========================================

function createTestWavBase64() {
    const sampleRate = 16000;
    const duration = 0.5;
    const sampleCount = sampleRate * duration;

    const buffer = new ArrayBuffer(44 + sampleCount * 2);
    const view = new DataView(buffer);

    function writeString(offset, value) {
        for (let i = 0; i < value.length; i++) {
            view.setUint8(offset + i, value.charCodeAt(i));
        }
    }

    // WAV header
    writeString(0, "RIFF");
    view.setUint32(4, 36 + sampleCount * 2, true);
    writeString(8, "WAVE");
    writeString(12, "fmt ");
    view.setUint32(16, 16, true);
    view.setUint16(20, 1, true);
    view.setUint16(22, 1, true);
    view.setUint32(24, sampleRate, true);
    view.setUint32(28, sampleRate * 2, true);
    view.setUint16(32, 2, true);
    view.setUint16(34, 16, true);
    writeString(36, "data");
    view.setUint32(40, sampleCount * 2, true);

    // Tạo âm thanh hình sin 440 Hz
    for (let i = 0; i < sampleCount; i++) {
        const sample =
            Math.sin(2 * Math.PI * 440 * i / sampleRate);

        view.setInt16(
            44 + i * 2,
            sample * 10000,
            true
        );
    }

    // Chuyển WAV thành Base64
    const bytes = new Uint8Array(buffer);
    let binary = "";

    for (let i = 0; i < bytes.length; i++) {
        binary += String.fromCharCode(bytes[i]);
    }

    return btoa(binary);
}

// ==========================================
// TEST BUTTON
// Không cần kết nối Broker
// ==========================================

testButton.addEventListener("click", () => {
    try {
        const testData = {
            msg_id: "test_" + Date.now(),
            text: "bật đèn phòng khách",
            inference_ms: 125.4,
            audio_format: "wav",
            audio_b64: createTestWavBase64()
        };

        processResult(testData, "TEST");

        addLog("Test data generated successfully");
    } catch (error) {
        addLog("Test error: " + error.message);
    }
});

// ==========================================
// MQTT CONNECTION
// ==========================================

if (typeof mqtt === "undefined") {
    connection.textContent = "MQTT library error";
    connection.className = "status offline";
    connectionInfo.textContent = "MQTT.js failed to load";
    addLog("MQTT.js library unavailable");
} else {
    const client = mqtt.connect(BROKER_URL, {
        clientId: "web_dashboard_" +
            Math.random().toString(16).slice(2),

        protocolVersion: 4,
        clean: true,
        reconnectPeriod: 3000,
        connectTimeout: 10000
    });

    // Kết nối thành công
    client.on("connect", () => {
        connection.textContent = "Connected";
        connection.className = "status online";

        brokerInfo.textContent = "Broker: " + BROKER_URL;
        connectionInfo.textContent =
            "MQTT connection established";

        addLog("Connected to MQTT Broker");

        client.subscribe(TOPIC_RESULT, { qos: 0 }, (error) => {
            if (error) {
                addLog("Subscribe failed: " + error.message);
            } else {
                addLog("Subscribed to: " + TOPIC_RESULT);
            }
        });
    });

    // Nhận dữ liệu MQTT
    client.on("message", (topic, payload) => {
        if (topic !== TOPIC_RESULT) return;

        try {
            const jsonString =
                new TextDecoder().decode(payload);

            const data = JSON.parse(jsonString);

            processResult(data, "MQTT");
        } catch (error) {
            addLog("Message processing error: " + error.message);
        }
    });

    // Mất kết nối
    client.on("offline", () => {
        connection.textContent = "Offline";
        connection.className = "status offline";

        connectionInfo.textContent = "Broker unavailable";

        addLog("MQTT client offline");
    });

    client.on("reconnect", () => {
        addLog("Reconnecting to broker...");
    });

    client.on("error", (error) => {
        addLog("MQTT error: " + error.message);
    });

    // Dọn dẹp khi rời trang
    window.addEventListener("beforeunload", () => {
        client.end();
    });
}
function speakText(text) {
    if (!("speechSynthesis" in window)) {
        addLog("Trình duyệt không hỗ trợ đọc văn bản");
        return;
    }

    window.speechSynthesis.cancel();

    const utterance = new SpeechSynthesisUtterance(text);
    utterance.lang = "vi-VN";
    utterance.rate = 1;
    utterance.pitch = 1;
    utterance.volume = 1;

    window.speechSynthesis.speak(utterance);
}