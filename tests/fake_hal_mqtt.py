#!/usr/bin/env python3
"""Plays the server side of the MQTT backend (proto_mqtt.c) against build/hassmic-host and a real Mosquitto broker,
with paho-mqtt as the reference client: online/will, info, run events, mic audio, thinking, TTS playback, volume, mute."""
import json, math, os, queue, shutil, signal, struct, subprocess, sys, tempfile, time

import paho.mqtt.client as mqtt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PORT = 18830
PREFIX = "hal/echo"
q = queue.Queue()


def get(pred, what, timeout=5):
    end = time.time() + timeout
    while True:
        try:
            m = q.get(timeout=max(0.05, end - time.time()))
        except queue.Empty:
            raise AssertionError(f"timeout waiting for {what}")
        if pred(m):
            return m
        if time.time() > end:
            raise AssertionError(f"timeout waiting for {what}")


def main():
    mosq = shutil.which("mosquitto") or "/usr/sbin/mosquitto"
    conf = tempfile.mktemp(suffix=".conf")
    open(conf, "w").write(f"listener {PORT} 127.0.0.1\nallow_anonymous true\n")
    play = tempfile.mktemp(suffix=".raw")
    broker = subprocess.Popen([mosq, "-c", conf], start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    proc = None
    try:
        time.sleep(0.5)
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="fake-hal")
        c.on_message = lambda cl, ud, m: q.put((m.topic, bytes(m.payload), m.retain))
        c.connect("127.0.0.1", PORT); c.loop_start(); c.subscribe(f"{PREFIX}/#")
        env = dict(os.environ, HASSMIC_PLAY=play)
        proc = subprocess.Popen([f"{ROOT}/build/hassmic-host", "-P", "mqtt", "-M", f"127.0.0.1:{PORT}", "-n", "Test Dot"],
                                env=env, start_new_session=True)
        t = f"{PREFIX}/test-dot"

        get(lambda m: m[0] == f"{t}/online" and m[1] == b"1", "online=1", 20)
        print("ok   online")
        info = json.loads(get(lambda m: m[0] == f"{t}/info", "info")[1])
        assert info["name"] == "Test Dot" and info["node"] == "test-dot", info
        print("ok   info:", info["model"], info["version"])
        get(lambda m: m[0] == f"{t}/state/volume", "volume state"); get(lambda m: m[0] == f"{t}/state/mute", "mute state")
        print("ok   retained volume and mute state")

        time.sleep(0.3)
        proc.send_signal(signal.SIGUSR1)                      # simulated wake word
        get(lambda m: m[0] == f"{t}/event/run" and m[1] == b"start", "run start")
        total = 0
        while total < 20000:
            total += len(get(lambda m: m[0] == f"{t}/audio/in", "mic audio")[1])
        print("ok   run start, mic audio:", total, "bytes")

        c.publish(f"{t}/cmd/thinking", b"")
        time.sleep(0.5)
        while not q.empty():
            q.get_nowait()
        time.sleep(0.5)
        try:
            get(lambda m: m[0] == f"{t}/audio/in", "no audio", 0.6)
            raise SystemExit("FAIL mic still streaming after cmd/thinking")
        except AssertionError:
            print("ok   mic stopped after cmd/thinking")

        tone = b"".join(struct.pack("<h", int(8000 * math.sin(i * 0.05))) for i in range(22050))
        c.publish(f"{t}/cmd/tts/begin", json.dumps({"rate": 22050, "channels": 1}))
        for i in range(0, len(tone), 8192):
            c.publish(f"{t}/cmd/tts/data", tone[i:i + 8192])
        c.publish(f"{t}/cmd/tts/end", b"")
        get(lambda m: m[0] == f"{t}/event/run" and m[1] == b"played", "played", 15)
        assert open(play, "rb").read().startswith(tone), "playback data mismatch"
        print("ok   TTS audio reached playback backend intact")

        c.publish(f"{t}/cmd/volume", b"40")
        get(lambda m: m[0] == f"{t}/state/volume" and m[1] == b"40", "volume 40")
        c.publish(f"{t}/cmd/mute", b"1")
        get(lambda m: m[0] == f"{t}/state/mute" and m[1] == b"1", "mute 1")
        print("ok   cmd/volume and cmd/mute answered in retained state")

        os.killpg(proc.pid, signal.SIGKILL); proc.wait(); proc = None
        get(lambda m: m[0] == f"{t}/online" and m[1] == b"0", "will (online=0)", 45)
        print("ok   broker published the will after the Echo vanished")
    finally:
        if proc:
            os.killpg(proc.pid, signal.SIGKILL); proc.wait()
        os.killpg(broker.pid, signal.SIGKILL); broker.wait()
        for f in (conf, play):
            if os.path.exists(f):
                os.unlink(f)


main()
print("PASS")
