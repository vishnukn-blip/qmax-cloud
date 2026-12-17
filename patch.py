import re, shutil

# ── Backup originals first ───────────────────────────────────────────────────
shutil.copy("app.py",    "app.py.bak")
shutil.copy("bridge.py", "bridge.py.bak")
print("✅ Backups created: app.py.bak, bridge.py.bak")

# ════════════════════════════════════════════════════════════════════════════
# PATCH 1: app.py — save thresholds to DB immediately when command is sent
# ════════════════════════════════════════════════════════════════════════════
with open("app.py", "r") as f:
    app = f.read()

OLD_CMD = '''    topic = f"{device_id}/command"
    try:
        mqtt_client.publish(topic, json.dumps(payload), qos=1)
        return jsonify({"ok": True, "seq": _seq, "payload": payload})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})'''

NEW_CMD = '''    # ── Save thresholds to DB immediately when PacketID=3 is sent ──────────
    if packet_id == 3:
        try:
            conn = get_db()
            cur = conn.cursor()
            cur.execute("""
                INSERT INTO device_thresholds (
                    device_id,
                    thr_sht_crt_crnt, thr_lck_rtr_crnt, thr_ovr_voltage, thr_sag_voltage,
                    thr_ovr_freq, thr_und_freq, thr_ovr_crnt, thr_dry_run_crnt, thr_imb_pct,
                    updated_at
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s, NOW())
                ON CONFLICT (device_id) DO UPDATE SET
                    thr_sht_crt_crnt = COALESCE(%s, device_thresholds.thr_sht_crt_crnt),
                    thr_lck_rtr_crnt = COALESCE(%s, device_thresholds.thr_lck_rtr_crnt),
                    thr_ovr_voltage  = COALESCE(%s, device_thresholds.thr_ovr_voltage),
                    thr_sag_voltage  = COALESCE(%s, device_thresholds.thr_sag_voltage),
                    thr_ovr_freq     = COALESCE(%s, device_thresholds.thr_ovr_freq),
                    thr_und_freq     = COALESCE(%s, device_thresholds.thr_und_freq),
                    thr_ovr_crnt     = COALESCE(%s, device_thresholds.thr_ovr_crnt),
                    thr_dry_run_crnt = COALESCE(%s, device_thresholds.thr_dry_run_crnt),
                    thr_imb_pct      = COALESCE(%s, device_thresholds.thr_imb_pct),
                    updated_at       = NOW()
            """, (
                device_id,
                extra.get("ShrtCrtCurrent"), extra.get("LockedRtrCrnt"),
                extra.get("OverVoltage"),     extra.get("SagVoltage"),
                extra.get("OvrFreq"),         extra.get("UndFreq"),
                extra.get("OverCurrent"),     extra.get("Under/DryCurrent"),
                extra.get("ImbalanceDtct"),
                extra.get("ShrtCrtCurrent"), extra.get("LockedRtrCrnt"),
                extra.get("OverVoltage"),     extra.get("SagVoltage"),
                extra.get("OvrFreq"),         extra.get("UndFreq"),
                extra.get("OverCurrent"),     extra.get("Under/DryCurrent"),
                extra.get("ImbalanceDtct"),
            ))
            conn.commit()
            conn.close()
            print(f"[{device_id}] Thresholds saved to DB on command send")
        except Exception as e:
            print(f"Threshold DB save error: {e}")
    # ─────────────────────────────────────────────────────────────────────────

    topic = f"{device_id}/command"
    try:
        mqtt_client.publish(topic, json.dumps(payload), qos=1)
        return jsonify({"ok": True, "seq": _seq, "payload": payload})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})'''

if OLD_CMD in app:
    app = app.replace(OLD_CMD, NEW_CMD)
    print("✅ PATCH 1 applied: threshold DB save on send")
else:
    print("❌ PATCH 1 FAILED — could not find target block in app.py")

# ════════════════════════════════════════════════════════════════════════════
# PATCH 2: app.py JS — refresh thresholds after send + auto-refresh interval
# ════════════════════════════════════════════════════════════════════════════
OLD_THR_JS = '''  sendCmd(3, extra);
}'''

NEW_THR_JS = '''  sendCmd(3, extra);
  // Refresh UI from DB after send
  setTimeout(refreshThresholds, 1500);
  setTimeout(refreshThresholds, 6000);
}'''

if OLD_THR_JS in app:
    app = app.replace(OLD_THR_JS, NEW_THR_JS, 1)
    print("✅ PATCH 2a applied: refreshThresholds after send")
else:
    print("❌ PATCH 2a FAILED — could not find sendThreshold end block")

OLD_INTERVALS = '''setInterval(refreshLatest,  5000);
setInterval(refreshHistory, 30000);
setInterval(refreshAcks,    10000);'''

NEW_INTERVALS = '''setInterval(refreshLatest,     5000);
setInterval(refreshHistory,   30000);
setInterval(refreshAcks,      10000);
setInterval(refreshThresholds, 30000);'''

if OLD_INTERVALS in app:
    app = app.replace(OLD_INTERVALS, NEW_INTERVALS)
    print("✅ PATCH 2b applied: auto-refresh thresholds every 30s")
else:
    print("❌ PATCH 2b FAILED — could not find setInterval block")

with open("app.py", "w") as f:
    f.write(app)

# ════════════════════════════════════════════════════════════════════════════
# PATCH 3: bridge.py — handle binary PacketID=3 before JSON parsing
# ════════════════════════════════════════════════════════════════════════════
with open("bridge.py", "r") as f:
    bridge = f.read()

OLD_MSG_START = '''def on_message(client, userdata, msg):
    topic = msg.topic
    payload_str = msg.payload.decode("utf-8", errors="replace")
    log.info(f"<- {topic}: {payload_str[:100]}")
    if topic.endswith("/will"):'''

NEW_MSG_START = '''def on_message(client, userdata, msg):
    topic = msg.topic
    payload_bytes = msg.payload
    payload_str = payload_bytes.decode("utf-8", errors="replace")
    log.info(f"<- {topic}: {payload_str[:100]}")

    # Detect binary THRESHOLD_SET_CMD: 1 byte PacketID + 9 floats = 37 bytes
    if len(payload_bytes) == 37 and payload_bytes[0] == THRESHOLD_SET_CMD:
        parts = topic.split("/")
        device_id = parts[0] if parts else "unknown"
        if device_id.isdigit() and len(device_id) == 15:
            handle_threshold_set_cmd(device_id, payload_bytes)
        else:
            log.warning(f"Binary threshold from invalid device_id '{device_id}', skipping.")
        return

    if topic.endswith("/will"):'''

if OLD_MSG_START in bridge:
    bridge = bridge.replace(OLD_MSG_START, NEW_MSG_START)
    print("✅ PATCH 3 applied: binary threshold detection in bridge")
else:
    print("❌ PATCH 3 FAILED — could not find on_message start in bridge.py")

with open("bridge.py", "w") as f:
    f.write(bridge)

print("\n🎉 All patches done! Now restart with: docker compose restart app bridge")
