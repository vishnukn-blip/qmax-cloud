import shutil
shutil.copy("app.py", "app.py.bak2")
print("✅ Backup: app.py.bak2")

with open("app.py", "r") as f:
    app = f.read()

# PATCH 1: Save thresholds to DB immediately on send
OLD1 = '''    topic = f"{device_id}/command"
    try:
        mqtt_client.publish(topic, json.dumps(payload), qos=1)
        return jsonify({"ok": True, "seq": _seq, "payload": payload})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})'''

NEW1 = '''    if packet_id == 3:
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

    topic = f"{device_id}/command"
    try:
        mqtt_client.publish(topic, json.dumps(payload), qos=1)
        return jsonify({"ok": True, "seq": _seq, "payload": payload})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})'''

if OLD1 in app:
    app = app.replace(OLD1, NEW1)
    print("✅ PATCH 1 done: threshold DB save on send")
else:
    print("❌ PATCH 1 FAILED")

# PATCH 2a: refresh thresholds after send
OLD2 = '''  sendCmd(3, extra);
}'''
NEW2 = '''  sendCmd(3, extra);
  setTimeout(refreshThresholds, 1500);
  setTimeout(refreshThresholds, 6000);
}'''
if OLD2 in app:
    app = app.replace(OLD2, NEW2, 1)
    print("✅ PATCH 2a done: refresh after send")
else:
    print("❌ PATCH 2a FAILED")

# PATCH 2b: auto-refresh interval
OLD3 = '''setInterval(refreshLatest,  5000);
setInterval(refreshHistory, 30000);
setInterval(refreshAcks,    10000);'''
NEW3 = '''setInterval(refreshLatest,     5000);
setInterval(refreshHistory,   30000);
setInterval(refreshAcks,      10000);
setInterval(refreshThresholds, 30000);'''
if OLD3 in app:
    app = app.replace(OLD3, NEW3)
    print("✅ PATCH 2b done: auto-refresh thresholds")
else:
    print("❌ PATCH 2b FAILED")

with open("app.py", "w") as f:
    f.write(app)
print("\n🎉 app.py patching complete!")
