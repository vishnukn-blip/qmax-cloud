import shutil
shutil.copy("bridge.py", "bridge.py.bak")
print("✅ Backup: bridge.py.bak")

with open("bridge.py", "r") as f:
    bridge = f.read()

OLD = '''def on_message(client, userdata, msg):
    topic = msg.topic
    payload_str = msg.payload.decode("utf-8", errors="replace")
    log.info(f"<- {topic}: {payload_str[:100]}")
    if topic.endswith("/will"):'''

NEW = '''def on_message(client, userdata, msg):
    topic = msg.topic
    payload_bytes = msg.payload
    payload_str = payload_bytes.decode("utf-8", errors="replace")
    log.info(f"<- {topic}: {payload_str[:100]}")

    if len(payload_bytes) == 37 and payload_bytes[0] == THRESHOLD_SET_CMD:
        parts = topic.split("/")
        device_id = parts[0] if parts else "unknown"
        if device_id.isdigit() and len(device_id) == 15:
            handle_threshold_set_cmd(device_id, payload_bytes)
        else:
            log.warning(f"Binary threshold from invalid device_id '{device_id}', skipping.")
        return

    if topic.endswith("/will"):'''

if OLD in bridge:
    bridge = bridge.replace(OLD, NEW)
    print("✅ PATCH 3 done: binary threshold detection")
else:
    print("❌ PATCH 3 FAILED")

with open("bridge.py", "w") as f:
    f.write(bridge)
print("\n🎉 bridge.py patching complete!")
