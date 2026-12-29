"""
Qmax Motor Monitor Dashboard
Flask server that:
  - Reads live data from PostgreSQL
  - Publishes MQTT commands to the device
  - Serves a real-time web dashboard
"""

import os
import json
import time
import threading
import psycopg2
import psycopg2.extras
import paho.mqtt.client as mqtt
from flask import Flask, jsonify, request, render_template_string
from datetime import datetime, timezone

app = Flask(__name__)

# ── Config ────────────────────────────────────────────────────────────────
PG_HOST     = os.environ.get("PG_HOST", "postgres")
PG_PORT     = int(os.environ.get("PG_PORT", "5432"))
PG_USER     = os.environ.get("PG_USER", "qmaxuser")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "qmaxpassword")
PG_DB       = os.environ.get("PG_DB", "qmaxdb")
MQTT_HOST   = os.environ.get("MQTT_HOST", "mosquitto")
MQTT_PORT   = int(os.environ.get("MQTT_PORT", "1883"))

# ── MQTT client ───────────────────────────────────────────────────────────
mqtt_client = mqtt.Client(client_id="qmax-dashboard")
mqtt_connected = False

def on_connect(client, userdata, flags, rc):
    global mqtt_connected
    if rc == 0:
        mqtt_connected = True
        print("Dashboard MQTT connected")
    else:
        print(f"Dashboard MQTT failed rc={rc}")

def on_disconnect(client, userdata, rc):
    global mqtt_connected
    mqtt_connected = False

mqtt_client.on_connect = on_connect
mqtt_client.on_disconnect = on_disconnect

def mqtt_connect_loop():
    while True:
        try:
            mqtt_client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            mqtt_client.loop_forever()
        except Exception as e:
            print(f"MQTT reconnecting: {e}")
            time.sleep(3)

threading.Thread(target=mqtt_connect_loop, daemon=True).start()

# ── PostgreSQL helper ─────────────────────────────────────────────────────
def get_db():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT,
        user=PG_USER, password=PG_PASSWORD, dbname=PG_DB
    )

# ── API: latest heartbeat ─────────────────────────────────────────────────
@app.route("/api/latest")
def api_latest():
    device_id = request.args.get("device_id", "860710081338181")
    try:
        conn = get_db()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT * FROM heartbeat_readings
            WHERE device_id = %s
            ORDER BY received_at DESC LIMIT 1
        """, (device_id,))
        row = cur.fetchone()
        conn.close()
        if row:
            row = dict(row)
            row["received_at"] = row["received_at"].isoformat()
            return jsonify({"ok": True, "data": row})
        return jsonify({"ok": False, "error": "No data"})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})

# ── API: history for charts (last N minutes or custom start/end) ──────────
@app.route("/api/history")
def api_history():
    device_id = request.args.get("device_id", "860710081338181")
    minutes   = int(request.args.get("minutes", "1440"))
    start_ts  = request.args.get("start")
    end_ts    = request.args.get("end")
    try:
        conn = get_db()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        if start_ts and end_ts:
            cur.execute("""
                SELECT received_at, voltage_ab, voltage_bc, voltage_ca,
                       current_ab, current_bc, current_ca,
                       active_power_ab, active_power_bc, active_power_ca,
                       frequency, energy_kwh, temperature, power_factor,
                       rssi, error_code, motor_status, power_status, mode,
                       flow_rate, pos_cum_flow, meter_date, time_to_surface, fault_timer_sec
                FROM heartbeat_readings
                WHERE device_id = %s
                  AND received_at >= %s::timestamptz
                  AND received_at <= %s::timestamptz
                ORDER BY received_at ASC
            """, (device_id, start_ts, end_ts))
        else:
            cur.execute("""
                SELECT received_at, voltage_ab, voltage_bc, voltage_ca,
                       current_ab, current_bc, current_ca,
                       active_power_ab, active_power_bc, active_power_ca,
                       frequency, energy_kwh, temperature, power_factor,
                       rssi, error_code, motor_status, power_status, mode,
                       flow_rate, pos_cum_flow, meter_date, time_to_surface, fault_timer_sec
                FROM heartbeat_readings
                WHERE device_id = %s
                  AND received_at > NOW() - make_interval(mins => %s)
                ORDER BY received_at ASC
            """, (device_id, minutes))
        rows = cur.fetchall()
        conn.close()
        result = []
        for r in rows:
            d = dict(r)
            d["received_at"] = d["received_at"].isoformat()
            result.append(d)
        return jsonify({"ok": True, "data": result})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})


# ── API: history for ALL devices (last N minutes) ─────────────────────────
@app.route("/api/history/all")
def api_history_all():
    minutes = int(request.args.get("minutes", "30"))
    device_ids = request.args.get("device_ids", None)
    try:
        conn = get_db()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        if device_ids:
            id_list = device_ids.split(",")
            cur.execute("""
                SELECT device_id, received_at, voltage_ab, voltage_bc, voltage_ca,
                       current_ab, current_bc, current_ca,
                       active_power_ab, active_power_bc, active_power_ca,
                       frequency, energy_kwh, temperature, power_factor,
                       rssi, error_code, motor_status, power_status,
                       flow_rate, pos_cum_flow, meter_date, time_to_surface, fault_timer_sec
                FROM heartbeat_readings
                WHERE device_id = ANY(%s)
                  AND received_at > NOW() - make_interval(mins => %s)
                ORDER BY device_id, received_at ASC
            """, (id_list, minutes))
        else:
            cur.execute("""
                SELECT device_id, received_at, voltage_ab, voltage_bc, voltage_ca,
                       current_ab, current_bc, current_ca,
                       active_power_ab, active_power_bc, active_power_ca,
                       frequency, energy_kwh, temperature, power_factor,
                       rssi, error_code, motor_status, power_status,
                       flow_rate, pos_cum_flow, meter_date, time_to_surface, fault_timer_sec
                FROM heartbeat_readings
                WHERE received_at > NOW() - make_interval(mins => %s)
                ORDER BY device_id, received_at ASC
            """, (minutes,))
        rows = cur.fetchall()
        conn.close()
        grouped = {}
        for r in rows:
            d = dict(r)
            d["received_at"] = d["received_at"].isoformat()
            dev = d.pop("device_id")
            grouped.setdefault(dev, []).append(d)
        return jsonify({"ok": True, "devices": list(grouped.keys()), "data": grouped})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})


# ── API: list devices ─────────────────────────────────────────────────────
@app.route("/api/devices")
def api_devices():
    try:
        conn = get_db()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("SELECT * FROM devices ORDER BY last_seen_at DESC")
        rows = [dict(r) for r in cur.fetchall()]
        conn.close()
        for r in rows:
            r["first_seen_at"] = r["first_seen_at"].isoformat()
            r["last_seen_at"]  = r["last_seen_at"].isoformat()
        return jsonify({"ok": True, "data": rows})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})

# ── API: recent ACKs ──────────────────────────────────────────────────────
@app.route("/api/acks")
def api_acks():
    device_id = request.args.get("device_id", "860710081338181")
    try:
        conn = get_db()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT packet_id, packet_name, msg_seq_no, error_code, error_msg, received_at
            FROM command_acks
            WHERE device_id = %s
            ORDER BY received_at DESC LIMIT 20
        """, (device_id,))
        rows = [dict(r) for r in cur.fetchall()]
        conn.close()
        for r in rows:
            r["received_at"] = r["received_at"].isoformat()
        return jsonify({"ok": True, "data": rows})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})


# ── API: get saved thresholds ─────────────────────────────────────────────
@app.route("/api/thresholds")
def api_thresholds():
    device_id = request.args.get("device_id", "860710081338181")
    try:
        conn = get_db()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT thr_sht_crt_crnt, thr_lck_rtr_crnt, thr_ovr_voltage, thr_sag_voltage,
                   thr_ovr_freq, thr_und_freq, thr_ovr_crnt, thr_dry_run_crnt, thr_imb_pct
            FROM device_thresholds
            WHERE device_id = %s
        """, (device_id,))
        row = cur.fetchone()
        conn.close()
        if row:
            return jsonify({"ok": True, "data": dict(row)})
        return jsonify({"ok": False, "error": "No thresholds saved yet"})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})

# ── API: send command ─────────────────────────────────────────────────────
_seq_app = 100
_seq_web = None

def next_web_seq():
    global _seq_web
    if _seq_web is None:
        try:
            conn = get_db()
            cur = conn.cursor()
            cur.execute("SELECT COALESCE(MAX(msg_seq_no), 10000) FROM command_acks WHERE msg_seq_no >= 10000 AND msg_seq_no < 60000")
            _seq_web = int(cur.fetchone()[0])
            conn.close()
        except Exception:
            _seq_web = 10000
    _seq_web += 1
    if _seq_web >= 60000:
        _seq_web = 10001
    return _seq_web

def check_ack_timeout(device_id, packet_id, seq):
    time.sleep(5)
    try:
        conn = get_db()
        cur = conn.cursor()
        cur.execute("SELECT 1 FROM command_acks WHERE device_id = %s AND msg_seq_no = %s", (device_id, seq))
        if not cur.fetchone():
            cur.execute("""
                INSERT INTO command_acks (
                    device_id, packet_id, packet_name, msg_seq_no, error_code, error_msg, raw_payload
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (device_id, packet_id, 'TIMEOUT', seq, 999, 'Command Timeout - Device Offline or No Internet', psycopg2.extras.Json({})))
            conn.commit()
        conn.close()
    except Exception as e:
        print(f"Timeout check error: {e}")

@app.route("/api/command", methods=["POST"])
def api_command():
    global _seq_app
    body      = request.json
    device_id = body.get("device_id", "860710081338181")
    packet_id = body.get("packet_id")
    extra     = body.get("extra", {})
    source    = body.get("source", "app")

    if source == "web":
        seq_to_use = next_web_seq()
    else:
        _seq_app += 1
        if _seq_app >= 10000:
            _seq_app = 100
        seq_to_use = _seq_app

    payload = {"PacketID": packet_id, "DeviceID": device_id, "MsgSeqNo": seq_to_use}
    payload.update(extra)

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

    topic = f"{device_id}/command"
    try:
        mqtt_client.publish(topic, json.dumps(payload), qos=1)
        threading.Thread(target=check_ack_timeout, args=(device_id, packet_id, seq_to_use), daemon=True).start()
        return jsonify({"ok": True, "seq": seq_to_use, "payload": payload})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})

# ── Dashboard HTML ────────────────────────────────────────────────────────
DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Qmax Monitor — Control Center</title>
<script src="https://cdnjs.cloudflare.com/ajax/libs/Chart.js/4.4.1/chart.umd.min.js"></script>
<style>
  @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;500;600;700&display=swap');

  :root {
    --sidebar-bg: #0b1324;
    --sidebar-border: #1e293b;
    --bg: #f1f5f9;
    --card: #ffffff;
    --border: #e2e8f0;
    --border-blue: #dbeafe;
    --primary: #0284c7;
    --blue: #2563eb;
    --blue-soft: #eff6ff;
    --success: #16a34a;
    --success-soft: #dcfce7;
    --warn: #d97706;
    --warn-soft: #fef3c7;
    --danger: #dc2626;
    --danger-soft: #fee2e2;
    --text: #0f172a;
    --text2: #64748b;
    --sans: 'Inter', -apple-system, BlinkMacSystemFont, sans-serif;
    --mono: 'JetBrains Mono', monospace;
    --shadow: 0 2px 10px rgba(15, 23, 42, 0.05);
  }

  * { box-sizing: border-box; margin: 0; padding: 0; }

  body {
    background: var(--bg);
    color: var(--text);
    font-family: var(--sans);
    min-height: 100vh;
    display: flex;
    line-height: 1.45;
  }

  /* ── Left Dark Navy Sidebar ── */
  .sidebar {
    width: 248px;
    flex-shrink: 0;
    background: linear-gradient(180deg, #0b1324 0%, #0f172a 100%);
    color: #e2e8f0;
    display: flex;
    flex-direction: column;
    position: sticky;
    top: 0;
    height: 100vh;
    border-right: 1px solid var(--sidebar-border);
    z-index: 40;
  }
  .sb-brand {
    padding: 20px 18px;
    display: flex;
    align-items: center;
    gap: 12px;
    border-bottom: 1px solid rgba(255,255,255,0.07);
  }
  .sb-logo {
    width: 38px; height: 38px;
    border-radius: 10px;
    background: linear-gradient(135deg, #0ea5e9, #2563eb);
    display: flex; align-items: center; justify-content: center;
    font-weight: 800; font-size: 18px; color: #fff;
    box-shadow: 0 4px 12px rgba(14, 165, 233, 0.35);
  }
  .sb-title { font-size: 14px; font-weight: 800; letter-spacing: 0.04em; color: #fff; }
  .sb-sub { font-size: 10px; font-weight: 600; letter-spacing: 0.08em; color: #38bdf8; text-transform: uppercase; }

  .sb-section {
    padding: 18px 18px 8px;
    font-size: 10px;
    font-weight: 700;
    letter-spacing: 0.1em;
    color: #64748b;
    text-transform: uppercase;
  }
  .sb-nav { padding: 4px 12px; display: flex; flex-direction: column; gap: 4px; flex: 1; }
  .nav-item {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 11px 14px;
    border-radius: 10px;
    color: #94a3b8;
    font-size: 13px;
    font-weight: 500;
    cursor: pointer;
    border: none;
    background: transparent;
    width: 100%;
    text-align: left;
    transition: all 0.15s ease;
  }
  .nav-item:hover { background: rgba(255,255,255,0.06); color: #f8fafc; }
  .nav-item.active {
    background: linear-gradient(90deg, #0284c7 0%, #2563eb 100%);
    color: #ffffff;
    font-weight: 600;
    box-shadow: 0 4px 14px rgba(2, 132, 199, 0.35);
  }
  .nav-left { display: flex; align-items: center; gap: 10px; }
  .nav-dot { width: 6px; height: 6px; border-radius: 50%; background: #fb923c; display: none; }
  .nav-item.active .nav-dot { display: block; }

  .sb-footer {
    padding: 14px 16px;
    border-top: 1px solid rgba(255,255,255,0.08);
    background: rgba(0,0,0,0.2);
  }
  .sb-dev-box {
    display: flex;
    align-items: center;
    gap: 10px;
  }
  .sb-avatar {
    width: 34px; height: 34px;
    border-radius: 50%;
    background: #1e293b;
    border: 1px solid #334155;
    display: flex; align-items: center; justify-content: center;
    font-weight: 700; font-size: 12px; color: #38bdf8;
  }
  .sb-dev-id { font-family: var(--mono); font-size: 11px; font-weight: 600; color: #f8fafc; }
  .sb-dev-role { font-size: 10px; color: #38bdf8; font-weight: 600; text-transform: uppercase; }

  /* ── Content Shell ── */
  .content-wrap {
    flex: 1;
    min-width: 0;
    display: flex;
    flex-direction: column;
    background: linear-gradient(180deg, #eff6ff 0%, #f8fafc 240px, #f1f5f9 100%);
  }

  /* ── Top Header ── */
  header {
    background: #ffffff;
    border-bottom: 1px solid #dbeafe;
    padding: 12px 24px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    flex-wrap: wrap;
    position: sticky;
    top: 0;
    z-index: 30;
    box-shadow: 0 2px 8px rgba(37, 99, 235, 0.05);
  }

  .header-left { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
  .device-picker {
    display: flex;
    align-items: center;
    gap: 8px;
    background: var(--blue-soft);
    border: 1px solid #bfdbfe;
    border-radius: 10px;
    padding: 5px 12px;
  }
  .device-picker label { font-size: 12px; font-weight: 700; color: #1d4ed8; }
  select {
    background: #ffffff;
    color: var(--text);
    border: 1px solid #cbd5e1;
    border-radius: 7px;
    padding: 5px 10px;
    font-family: var(--mono);
    font-size: 13px;
    font-weight: 600;
    cursor: pointer;
    outline: none;
  }
  select:focus { border-color: var(--blue); }

  .header-right { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
  .pill {
    display: inline-flex; align-items: center; gap: 6px;
    padding: 6px 12px; border-radius: 999px; font-size: 12px; font-weight: 600;
    border: 1px solid transparent;
  }
  .pill-live { background: var(--success-soft); color: #15803d; border-color: #bbf7d0; }
  .pill-offline { background: var(--danger-soft); color: #b91c1c; border-color: #fecaca; }
  .pill-offline .live-dot { background: var(--danger); animation: none; }
  .pill-mode-auto { background: #e0f2fe; color: #0369a1; border-color: #bae6fd; }
  .pill-mode-manual { background: var(--warn-soft); color: #b45309; border-color: #fde68a; }
  .live-dot { width: 7px; height: 7px; border-radius: 50%; background: var(--success); animation: pulse 2s infinite; }
  @keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.35; } }

  .btn-refresh {
    background: #ffffff; border: 1px solid #cbd5e1; color: var(--text);
    padding: 6px 12px; border-radius: 8px; font-size: 12px; font-weight: 600; cursor: pointer;
  }
  .btn-refresh:hover { background: var(--blue-soft); border-color: #93c5fd; color: #1d4ed8; }

  .mobile-menu-btn {
    display: none; background: var(--blue); color: #fff; border: none;
    border-radius: 8px; padding: 6px 10px; font-size: 14px; font-weight: 700; cursor: pointer;
  }

  /* ── Main Area ── */
  .main {
    padding: 20px 24px 40px;
    display: flex;
    flex-direction: column;
    gap: 18px;
    max-width: 1400px;
    width: 100%;
    margin: 0 auto;
  }

  .error-banner {
    background: var(--danger-soft); border: 1px solid #fecaca; color: #991b1b;
    border-radius: 10px; padding: 12px 16px; font-size: 13px; font-weight: 600; display: none;
  }

  /* ── Last Updated Telemetry Bar ── */
  .last-seen-bar {
    background: linear-gradient(90deg, #ffffff 0%, #eff6ff 100%);
    border: 1px solid #bfdbfe;
    border-left: 4px solid #2563eb;
    border-radius: 12px;
    padding: 11px 18px;
    display: flex; align-items: center; justify-content: space-between; gap: 14px; flex-wrap: wrap;
    box-shadow: var(--shadow);
  }
  .last-seen-item { display: flex; align-items: center; gap: 8px; font-size: 13px; }
  .last-seen-label { font-size: 11px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em; color: #1d4ed8; }
  .last-seen-val { font-family: var(--mono); font-weight: 600; color: var(--text); }

  /* ── Section Visibility ── */
  .view-section { display: flex; flex-direction: column; gap: 18px; }
  .view-hidden { display: none !important; }

  /* ── Cards ── */
  .card {
    background: var(--card);
    border: 1px solid var(--border-blue);
    border-radius: 14px;
    overflow: hidden;
    box-shadow: var(--shadow);
  }
  .card-banner {
    background: linear-gradient(90deg, #1d4ed8 0%, #0284c7 100%);
    color: #fff;
    padding: 13px 20px;
    display: flex; align-items: center; justify-content: space-between; gap: 12px; flex-wrap: wrap;
  }
  .card-banner.teal { background: linear-gradient(90deg, #0369a1 0%, #0d9488 100%); }
  .card-banner.navy { background: linear-gradient(90deg, #1e3a8a 0%, #2563eb 100%); }
  .section-title { font-size: 15px; font-weight: 700; color: #fff; }
  .section-sub { font-size: 12px; color: #dbeafe; margin-top: 1px; }
  .card-body { padding: 18px 20px; }

  /* ── Top Motor + Faults Grid ── */
  .top-grid { display: grid; grid-template-columns: 1.35fr 1fr; gap: 16px; }
  @media (max-width: 1024px) { .top-grid { grid-template-columns: 1fr; } }

  .motor-row { display: flex; align-items: center; justify-content: space-between; gap: 16px; flex-wrap: wrap; }
  .status-badges { display: flex; align-items: center; gap: 18px; flex-wrap: wrap; }
  .mini-label { font-size: 11px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em; color: var(--text2); margin-bottom: 5px; }
  .badge { display: inline-flex; align-items: center; padding: 5px 13px; border-radius: 8px; font-family: var(--mono); font-size: 13px; font-weight: 700; }
  .badge-on { background: var(--success-soft); color: #15803d; border: 1px solid #86efac; }
  .badge-off { background: #f1f5f9; color: var(--text2); border: 1px solid #cbd5e1; }
  .badge-warn { background: var(--warn-soft); color: #b45309; border: 1px solid #fcd34d; }

  .btn-group { display: flex; gap: 8px; flex-wrap: wrap; }
  .btn { border: none; border-radius: 8px; padding: 9px 16px; font-family: var(--sans); font-size: 13px; font-weight: 700; cursor: pointer; transition: opacity 0.15s; }
  .btn-on { background: var(--success); color: #fff; }
  .btn-off { background: var(--danger); color: #fff; }
  .btn-disabled { background: #e2e8f0 !important; color: #94a3b8 !important; cursor: not-allowed !important; }
  .btn-cmd { background: var(--blue); color: #fff; }
  .btn-outline { background: #fff; color: var(--text); border: 1px solid #cbd5e1; }
  .btn-outline:hover { background: var(--blue-soft); border-color: #93c5fd; color: #1d4ed8; }
  .cmd-result { font-family: var(--mono); font-size: 12px; color: #1d4ed8; background: var(--blue-soft); padding: 7px 10px; border-radius: 6px; margin-top: 10px; display: none; }

  /* ── Nimble-Style Parameter Cards (with Gauges & Sparklines) ── */
  .param-grid {
    display: grid;
    grid-template-columns: repeat(3, 1fr);
    gap: 16px;
  }
  @media (max-width: 1120px) { .param-grid { grid-template-columns: repeat(2, 1fr); } }
  @media (max-width: 680px) { .param-grid { grid-template-columns: 1fr; } }

  .p-card {
    background: #ffffff;
    border: 1px solid #e2e8f0;
    border-top: 4px solid #2563eb;
    border-radius: 14px;
    padding: 16px 18px 14px;
    box-shadow: var(--shadow);
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    transition: transform 0.15s ease, box-shadow 0.15s ease;
  }
  .p-card:hover { transform: translateY(-2px); box-shadow: 0 8px 20px rgba(37, 99, 235, 0.09); }
  .p-card.c-cyan { border-top-color: #06b6d4; }
  .p-card.c-emerald { border-top-color: #10b981; }
  .p-card.c-indigo { border-top-color: #6366f1; }
  .p-card.c-amber { border-top-color: #f59e0b; }
  .p-card.c-rose { border-top-color: #f43f5e; }

  .p-top { display: flex; align-items: center; justify-content: space-between; gap: 8px; margin-bottom: 10px; }
  .p-name { font-size: 11px; font-weight: 700; color: #475569; text-transform: uppercase; letter-spacing: 0.05em; }
  .p-badge { font-size: 10px; font-weight: 700; padding: 2px 9px; border-radius: 999px; border: 1px solid; }
  .p-badge.ok { background: #eff6ff; color: #1d4ed8; border-color: #bfdbfe; }
  .p-badge.green { background: #ecfdf5; color: #047857; border-color: #a7f3d0; }
  .p-badge.warn { background: #fffbeb; color: #b45309; border-color: #fde68a; }
  .p-badge.crit { background: #fef2f2; color: #b91c1c; border-color: #fecaca; }

  .p-mid { display: flex; align-items: baseline; justify-content: space-between; gap: 10px; margin-bottom: 10px; }
  .p-val-wrap { display: flex; align-items: baseline; gap: 5px; }
  .p-val { font-size: 28px; font-weight: 800; color: var(--text); font-family: var(--sans); letter-spacing: -0.02em; }
  .p-unit { font-size: 13px; font-weight: 600; color: var(--text2); }
  .p-range { text-align: right; font-size: 10px; color: var(--text2); font-weight: 600; }
  .p-range span { display: block; color: var(--text); font-family: var(--mono); font-size: 11px; }

  .p-visual { height: 64px; display: flex; align-items: center; justify-content: center; margin-bottom: 8px; }
  .p-visual svg { width: 100%; height: 100%; overflow: visible; }

  .p-foot {
    border-top: 1px solid #f1f5f9;
    padding-top: 8px;
    display: flex; align-items: center; justify-content: space-between;
    font-size: 11px; color: var(--text2); font-weight: 500;
  }

  /* ── 3-Phase Analyzer Table ── */
  .analyzer-table { width: 100%; border-collapse: collapse; font-size: 13px; }
  .analyzer-table th {
    text-align: left; padding: 11px 14px; font-size: 11px; font-weight: 700;
    color: #475569; text-transform: uppercase; letter-spacing: 0.05em;
    border-bottom: 1px solid var(--border); background: #f8fafc;
  }
  .analyzer-table th:last-child { color: var(--blue); }
  .analyzer-table td { padding: 11px 14px; border-bottom: 1px solid var(--border); font-family: var(--mono); font-size: 13px; }
  .analyzer-table td:first-child { font-family: var(--sans); font-weight: 600; color: var(--text); }
  .analyzer-table td:last-child { font-weight: 700; color: var(--blue); background: #eff6ff; }
  .analyzer-table tr:last-child td { border-bottom: none; }
  .freq-pill {
    background: #fef3c7; color: #92400e; border: 1px solid #fde68a;
    padding: 4px 12px; border-radius: 999px; font-family: var(--mono); font-size: 12px; font-weight: 700;
  }

  /* ── Charts & History ── */
  .range-controls { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
  .custom-range { display: none; align-items: center; gap: 8px; flex-wrap: wrap; }
  .custom-range input {
    border: 1px solid #cbd5e1; border-radius: 6px; padding: 5px 8px;
    font-family: var(--mono); font-size: 12px; background: #fff; color: var(--text);
  }
  .charts-2col { display: grid; grid-template-columns: repeat(2, 1fr); gap: 16px; }
  @media (max-width: 960px) { .charts-2col { grid-template-columns: 1fr; } }
  .chart-box { background: #fff; border: 1px solid #e2e8f0; border-radius: 12px; padding: 15px 16px; }
  .chart-head { margin-bottom: 10px; }
  .chart-title { font-size: 14px; font-weight: 700; color: var(--text); }
  .chart-sub { font-size: 11px; color: var(--text2); text-transform: uppercase; letter-spacing: 0.04em; }

  /* ── Advanced Commands ── */
  .adv-tabs { display: flex; gap: 8px; margin-bottom: 14px; flex-wrap: wrap; }
  .adv-tab {
    background: #f1f5f9; border: 1px solid #e2e8f0; color: #475569;
    border-radius: 8px; padding: 7px 14px; font-size: 13px; font-weight: 600; cursor: pointer;
  }
  .adv-tab.active { background: var(--blue); border-color: var(--blue); color: #fff; }
  .adv-tab-content { display: none; }
  .adv-tab-content.active { display: block; }
  .adv-desc { font-size: 12px; color: var(--text2); margin-bottom: 12px; }
  .adv-grid { display: grid; grid-template-columns: repeat(3, 1fr); gap: 14px; }
  @media (max-width: 900px) { .adv-grid { grid-template-columns: 1fr; } }
  .adv-group { background: #f8fafc; border: 1px solid #e2e8f0; border-radius: 10px; padding: 14px; }
  .adv-group-title { font-size: 12px; font-weight: 700; color: #1d4ed8; text-transform: uppercase; margin-bottom: 10px; }
  .adv-field { display: flex; flex-direction: column; gap: 4px; margin-bottom: 10px; }
  .adv-field:last-child { margin-bottom: 0; }
  .adv-label { font-size: 12px; font-weight: 600; color: #334155; }
  .adv-row { display: flex; align-items: center; gap: 10px; margin-bottom: 10px; flex-wrap: wrap; }
  .adv-input {
    background: #fff; border: 1px solid #cbd5e1; color: var(--text);
    border-radius: 7px; padding: 7px 10px; font-family: var(--mono); font-size: 13px; width: 100%;
  }
  .adv-input-inline { width: 180px; }

  /* ── ACK Table ── */
  .ack-table { width: 100%; border-collapse: collapse; font-size: 13px; }
  .ack-table th {
    text-align: left; padding: 10px 12px; font-size: 11px; font-weight: 700;
    color: #475569; text-transform: uppercase; border-bottom: 1px solid var(--border); background: #f8fafc;
  }
  .ack-table td { padding: 10px 12px; border-bottom: 1px solid var(--border); font-family: var(--mono); font-size: 12px; }
  .ack-table tr:last-child td { border-bottom: none; }
  .ok-text { color: var(--success); font-weight: 700; }
  .err-text { color: var(--danger); font-weight: 700; }
  .src-web { color: var(--blue); font-weight: 700; }
  .src-app { color: var(--text2); font-weight: 600; }

  @media (max-width: 860px) {
    .sidebar { position: fixed; left: -260px; transition: left 0.2s ease; }
    .sidebar.open { left: 0; }
    .mobile-menu-btn { display: inline-flex; }
  }
</style>
</head>
<body>

<!-- Left Sidebar -->
<aside class="sidebar" id="sidebar">
  <div class="sb-brand">
    <div class="sb-logo">Q</div>
    <div>
      <div class="sb-title">QMAX MONITOR</div>
      <div class="sb-sub">Motor Control Center</div>
    </div>
  </div>

  <div class="sb-section">Dashboard</div>
  <nav class="sb-nav">
    <button class="nav-item active" onclick="switchView('overview', this)">
      <span class="nav-left"><span>⚡</span><span>Overview</span></span>
      <span class="nav-dot"></span>
    </button>
    <button class="nav-item" onclick="switchView('motor', this)">
      <span class="nav-left"><span>⚙️</span><span>Motor &amp; Commands</span></span>
      <span class="nav-dot"></span>
    </button>
    <button class="nav-item" onclick="switchView('electrical', this)">
      <span class="nav-left"><span>📊</span><span>Electrical Stats</span></span>
      <span class="nav-dot"></span>
    </button>
    <button class="nav-item" onclick="switchView('flow', this)">
      <span class="nav-left"><span>💧</span><span>Flow &amp; Health</span></span>
      <span class="nav-dot"></span>
    </button>
    <button class="nav-item" onclick="switchView('acks', this)">
      <span class="nav-left"><span>📜</span><span>Command ACK Log</span></span>
      <span class="nav-dot"></span>
    </button>
  </nav>

  <div class="sb-footer">
    <div class="sb-dev-box">
      <div class="sb-avatar">ID</div>
      <div>
        <div class="sb-dev-id" id="sb-device-id">—</div>
        <div class="sb-dev-role">Active Device</div>
      </div>
    </div>
  </div>
</aside>

<!-- Main Content Area -->
<div class="content-wrap">
  <header>
    <div class="header-left">
      <button class="mobile-menu-btn" onclick="document.getElementById('sidebar').classList.toggle('open')">☰</button>
      <div class="device-picker">
        <label for="device-select">Device ID</label>
        <select id="device-select" onchange="setDevice(this.value)"></select>
      </div>
      <span class="pill pill-mode-manual" id="header-mode-pill">MODE: —</span>
    </div>
    <div class="header-right">
      <span class="pill pill-offline" id="live-status-pill"><span class="live-dot"></span><span id="last-update">POWER OFF</span></span>
      <button class="btn-refresh" onclick="refreshAll()">↻ Refresh</button>
    </div>
  </header>

  <div class="main">
    <div class="error-banner" id="error-banner"></div>

    <!-- Last Updated Telemetry Bar -->
    <div class="last-seen-bar">
      <div class="last-seen-item">
        <span class="last-seen-label">Active Device:</span>
        <span class="last-seen-val" id="bar-device-id">—</span>
      </div>
      <div class="last-seen-item">
        <span class="last-seen-label">Last Data Received:</span>
        <span class="last-seen-val" id="bar-last-updated">—</span>
        <span class="pill pill-mode-auto" id="bar-age-pill" style="padding:2px 9px;font-size:11px;">—</span>
      </div>
    </div>

    <!-- VIEW: Motor & System Faults + Advanced Commands -->
    <div class="view-section" data-views="overview motor">
      <div class="top-grid">
        <div class="card">
          <div class="card-banner">
            <div>
              <div class="section-title">Motor Control &amp; Operation</div>
              <div class="section-sub">Live motor state, power status, and remote commands</div>
            </div>
          </div>
          <div class="card-body">
            <div class="motor-row">
              <div class="status-badges">
                <div>
                  <div class="mini-label">Motor Status</div>
                  <div class="badge badge-off" id="motor-badge">OFF</div>
                </div>
                <div>
                  <div class="mini-label">Mode Status</div>
                  <div class="badge badge-off" id="mode-badge">—</div>
                </div>
                <div>
                  <div class="mini-label">Power Status</div>
                  <div class="badge badge-off" id="power-badge">—</div>
                </div>
              </div>
              <div>
                <div class="mini-label">Controls</div>
                <div class="btn-group">
                  <button class="btn btn-on" id="btn-motor-on" onclick="motorControl(1)">MOTOR ON</button>
                  <button class="btn btn-off" id="btn-motor-off" onclick="motorControl(0)">MOTOR OFF</button>
                  <button class="btn btn-outline" onclick="sendCmd(6,{})">Reset Error</button>
                  <button class="btn btn-outline" onclick="sendCmd(11,{})">Restart</button>
                </div>
              </div>
            </div>
            <div class="cmd-result" id="cmd-result"></div>
          </div>
        </div>

        <div class="card">
          <div class="card-banner teal">
            <div>
              <div class="section-title">System Faults &amp; Diagnostics</div>
              <div class="section-sub">Protection status and active fault countdown</div>
            </div>
          </div>
          <div class="card-body">
            <div style="display:flex;align-items:center;justify-content:space-between;gap:14px;flex-wrap:wrap;">
              <div>
                <div class="mini-label">Fault Status</div>
                <div style="font-family:var(--mono);font-size:16px;font-weight:700;" id="error-display">—</div>
              </div>
              <div id="card-fault-timer" style="display:none;background:var(--danger-soft);border:1px solid #fecaca;padding:8px 14px;border-radius:8px;">
                <div class="mini-label" style="color:#991b1b;">Fault Timer</div>
                <div style="font-family:var(--mono);font-size:18px;font-weight:700;color:var(--danger);"><span id="val-fault-timer">—</span> s</div>
              </div>
            </div>
          </div>
        </div>
      </div>

      <!-- Advanced Commands Panel -->
      <div class="card">
        <div class="card-banner teal">
          <div>
            <div class="section-title">Advanced Commands</div>
            <div class="section-sub">Configure operating mode, calibration, and protection thresholds</div>
          </div>
        </div>
        <div class="card-body">
          <div class="adv-tabs">
            <button class="adv-tab active" onclick="showTab('tab-mode', this)">Mode Control</button>
            <button class="adv-tab" onclick="showTab('tab-calib-val', this)">Calibrate by Value</button>
            <button class="adv-tab" onclick="showTab('tab-threshold', this)">Threshold Setting</button>
          </div>

          <div class="adv-tab-content active" id="tab-mode">
            <div class="adv-desc">PacketID 5 — Switches between Manual (0) and Auto (1) mode.</div>
            <div class="adv-row">
              <label class="adv-label">Mode</label>
              <select id="mode-val">
                <option value="0">0 – Manual</option>
                <option value="1">1 – Auto</option>
              </select>
              <button class="btn btn-cmd" onclick="sendModeControl(this)">Send Mode Control</button>
              <span id="status-mode" style="font-family:var(--mono);font-size:12px;font-weight:600;"></span>
            </div>
          </div>

          <div class="adv-tab-content" id="tab-calib-val">
            <div class="adv-desc">PacketID 7 — Auto-calibrates by comparing measured vs expected values.</div>
            <div class="adv-row">
              <label class="adv-label" style="min-width:120px;">Calib Type</label>
              <select id="cv-type">
                <option value="0">Voltage</option>
                <option value="1">Current</option>
              </select>
            </div>
            <div class="adv-row">
              <label class="adv-label" style="min-width:120px;">Current Value</label>
              <input class="adv-input adv-input-inline" id="cv-current" type="number" step="0.001" placeholder="Measured reading">
            </div>
            <div class="adv-row">
              <label class="adv-label" style="min-width:120px;">Expected Value</label>
              <input class="adv-input adv-input-inline" id="cv-expected" type="number" step="0.001" placeholder="True/reference value">
            </div>
            <div class="adv-row" style="margin-top:8px;">
              <button class="btn btn-cmd" onclick="sendCalibByValue(this)">Send Calibrate by Value</button>
              <span id="status-calib" style="font-family:var(--mono);font-size:12px;font-weight:600;"></span>
            </div>
          </div>

          <div class="adv-tab-content" id="tab-threshold">
            <div class="adv-desc">PacketID 3 — Saves protection thresholds to device flash.</div>
            <div class="adv-grid">
              <div class="adv-group">
                <div class="adv-group-title">Voltage</div>
                <div class="adv-field"><label class="adv-label">Sag Voltage (V)</label><input class="adv-input" id="thr-sag" type="number" placeholder="150–400"></div>
                <div class="adv-field"><label class="adv-label">Over Voltage (V)</label><input class="adv-input" id="thr-ov" type="number" placeholder="400–490"></div>
              </div>
              <div class="adv-group">
                <div class="adv-group-title">Current</div>
                <div class="adv-field"><label class="adv-label">Over Current (A)</label><input class="adv-input" id="thr-oc" type="number" step="0.1" placeholder="1–50"></div>
                <div class="adv-field"><label class="adv-label">Under/Dry Run (A)</label><input class="adv-input" id="thr-dry" type="number" step="0.1" placeholder="1–50"></div>
                <div class="adv-field"><label class="adv-label">Short Circuit (A)</label><input class="adv-input" id="thr-sht" type="number" step="0.1" placeholder="1–100"></div>
                <div class="adv-field"><label class="adv-label">Locked Rotor (A)</label><input class="adv-input" id="thr-lkr" type="number" step="0.1" placeholder="1–100"></div>
              </div>
              <div class="adv-group">
                <div class="adv-group-title">Frequency &amp; Imbalance</div>
                <div class="adv-field"><label class="adv-label">Under Freq (Hz)</label><input class="adv-input" id="thr-uf" type="number" step="0.1" placeholder="40–60"></div>
                <div class="adv-field"><label class="adv-label">Over Freq (Hz)</label><input class="adv-input" id="thr-of" type="number" step="0.1" placeholder="50–70"></div>
                <div class="adv-field"><label class="adv-label">Imbalance %</label><input class="adv-input" id="thr-imb" type="number" placeholder="1–100"></div>
              </div>
            </div>
            <div class="adv-row" style="margin-top:12px;">
              <button class="btn btn-cmd" onclick="sendThreshold(this)">Send Threshold Setting</button>
              <span id="status-threshold" style="font-family:var(--mono);font-size:12px;font-weight:600;"></span>
            </div>
          </div>
        </div>
      </div>
    </div>

    <!-- VIEW: Parameter Cards (Nimble Style with Gauges & Sparklines) -->
    <div class="view-section" data-views="overview flow">
      <div class="param-grid">
        <div class="p-card">
          <div class="p-top"><span class="p-name">Frequency</span><span class="p-badge ok" id="badge-freq">NORMAL</span></div>
          <div class="p-mid">
            <div class="p-val-wrap"><span class="p-val" id="val-freq">—</span><span class="p-unit">Hz</span></div>
            <div class="p-range">SAFE RANGE<span>45–55 Hz</span></div>
          </div>
          <div class="p-visual" id="vis-freq"></div>
          <div class="p-foot"><span class="card-ts">—</span><span>SCALE 40–60</span></div>
        </div>

        <div class="p-card c-emerald">
          <div class="p-top"><span class="p-name">Energy</span><span class="p-badge green">ACTIVE</span></div>
          <div class="p-mid">
            <div class="p-val-wrap"><span class="p-val" id="val-kwh">—</span><span class="p-unit">kWh</span></div>
            <div class="p-range">METER<span>TOTAL</span></div>
          </div>
          <div class="p-visual" id="vis-kwh"></div>
          <div class="p-foot"><span class="card-ts">—</span><span>24H TREND</span></div>
        </div>

        <div class="p-card c-indigo">
          <div class="p-top"><span class="p-name">Power Factor</span><span class="p-badge ok">NORMAL</span></div>
          <div class="p-mid">
            <div class="p-val-wrap"><span class="p-val" id="val-pf">—</span><span class="p-unit">PF</span></div>
            <div class="p-range">TARGET<span>0.80–1.00</span></div>
          </div>
          <div class="p-visual" id="vis-pf"></div>
          <div class="p-foot"><span class="card-ts">—</span><span>SCALE 0–1.0</span></div>
        </div>

        <div class="p-card c-amber">
          <div class="p-top"><span class="p-name">Temperature</span><span class="p-badge ok" id="badge-temp">NORMAL</span></div>
          <div class="p-mid">
            <div class="p-val-wrap"><span class="p-val" id="val-temp">—</span><span class="p-unit">°C</span></div>
            <div class="p-range">SAFE RANGE<span>0–75 °C</span></div>
          </div>
          <div class="p-visual" id="vis-temp"></div>
          <div class="p-foot"><span class="card-ts">—</span><span>SCALE 0–100</span></div>
        </div>

        <div class="p-card c-cyan">
          <div class="p-top"><span class="p-name">Signal (RSSI)</span><span class="p-badge green">ONLINE</span></div>
          <div class="p-mid">
            <div class="p-val-wrap"><span class="p-val" id="val-rssi">—</span><span class="p-unit">dBm</span></div>
            <div class="p-range">LINK<span>GSM / LTE</span></div>
          </div>
          <div class="p-visual" id="vis-rssi"></div>
          <div class="p-foot"><span class="card-ts">—</span><span>24H TREND</span></div>
        </div>

        <div class="p-card">
          <div class="p-top"><span class="p-name">Flow Rate</span><span class="p-badge ok">NORMAL</span></div>
          <div class="p-mid">
            <div class="p-val-wrap"><span class="p-val" id="val-flow">—</span><span class="p-unit">m³/h</span></div>
            <div class="p-range">FLOW<span>REAL-TIME</span></div>
          </div>
          <div class="p-visual" id="vis-flow"></div>
          <div class="p-foot"><span class="card-ts">—</span><span>24H TREND</span></div>
        </div>

        <div class="p-card c-indigo">
          <div class="p-top"><span class="p-name">Cumulative Flow</span><span class="p-badge green">METER</span></div>
          <div class="p-mid">
            <div class="p-val-wrap"><span class="p-val" id="val-cumflow">—</span><span class="p-unit">m³</span></div>
            <div class="p-range">TOTALIZER<span>POS CUM</span></div>
          </div>
          <div class="p-visual" id="vis-cumflow"></div>
          <div class="p-foot"><span class="card-ts">—</span><span>CUMULATIVE</span></div>
        </div>

        <div class="p-card c-cyan">
          <div class="p-top"><span class="p-name">Time to Surface</span><span class="p-badge ok">TIMER</span></div>
          <div class="p-mid">
            <div class="p-val-wrap"><span class="p-val" id="val-tts">—</span><span class="p-unit">sec</span></div>
            <div class="p-range">ELAPSED<span>SURFACE</span></div>
          </div>
          <div class="p-visual" id="vis-tts"></div>
          <div class="p-foot"><span class="card-ts">—</span><span>FLOW ELAPSED</span></div>
        </div>

        <div class="p-card c-rose">
          <div class="p-top"><span class="p-name">Device Meter Clock</span><span class="p-badge ok">CLOCK</span></div>
          <div class="p-mid">
            <div class="p-val-wrap"><span class="p-val" id="val-meter-date" style="font-size:20px;">—</span></div>
            <div class="p-range">LAST SYNC<span id="val-last-time">—</span></div>
          </div>
          <div class="p-visual" id="vis-clock">
            <div style="text-align:center;">
              <div style="font-family:var(--mono);font-size:13px;font-weight:700;color:#1d4ed8;" id="val-last-date">—</div>
              <div style="font-size:11px;color:var(--text2);margin-top:2px;">Server Received Timestamp</div>
            </div>
          </div>
          <div class="p-foot"><span class="card-ts">—</span><span>DEVICE &amp; SERVER</span></div>
        </div>
      </div>
    </div>

    <!-- VIEW: 3-Phase Analyzer & Electrical History -->
    <div class="view-section" data-views="overview electrical">
      <div class="card">
        <div class="card-banner navy">
          <div>
            <div class="section-title">3-Phase Parameter Analyzer</div>
            <div class="section-sub">Comprehensive real-time telemetry breakdown across all phases</div>
          </div>
          <div class="freq-pill">System Frequency: <span id="analyzer-freq">—</span> Hz</div>
        </div>
        <div style="overflow-x:auto;">
          <table class="analyzer-table">
            <thead>
              <tr>
                <th>Parameter</th>
                <th>Phase A (AB)</th>
                <th>Phase B (BC)</th>
                <th>Phase C (CA)</th>
                <th>Total / Average</th>
              </tr>
            </thead>
            <tbody>
              <tr><td>Voltage LL (Line-to-Line)</td><td id="an-v-ab">—</td><td id="an-v-bc">—</td><td id="an-v-ca">—</td><td id="an-v-avg">—</td></tr>
              <tr><td>Current (Phase Currents)</td><td id="an-i-ab">—</td><td id="an-i-bc">—</td><td id="an-i-ca">—</td><td id="an-i-avg">—</td></tr>
              <tr><td>Active Power</td><td id="an-p-ab">—</td><td id="an-p-bc">—</td><td id="an-p-ca">—</td><td id="an-p-tot">—</td></tr>
              <tr><td>Reactive Power</td><td id="an-q-ab">—</td><td id="an-q-bc">—</td><td id="an-q-ca">—</td><td id="an-q-tot">—</td></tr>
              <tr><td>Apparent Power</td><td id="an-s-ab">—</td><td id="an-s-bc">—</td><td id="an-s-ca">—</td><td id="an-s-tot">—</td></tr>
              <tr><td>Power Factor</td><td>—</td><td>—</td><td>—</td><td id="an-pf">—</td></tr>
              <tr><td>Grid Frequency</td><td>—</td><td>—</td><td>—</td><td id="an-freq">—</td></tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <div class="card-banner">
          <div>
            <div class="section-title">Electrical &amp; Flow History</div>
            <div class="section-sub"><span id="history-count">0</span> stored readings in selected range</div>
          </div>
          <div class="range-controls">
            <label for="time-range" style="font-size:12px;font-weight:700;color:#dbeafe;text-transform:uppercase;">Time Range</label>
            <select id="time-range" onchange="onTimeRangeChange()">
              <option value="30">Last 30 minutes</option>
              <option value="60">Last hour</option>
              <option value="1440" selected>Last 24 hours</option>
              <option value="10080">Last 7 days</option>
              <option value="custom">Custom dates</option>
            </select>
            <div class="custom-range" id="custom-range">
              <input type="datetime-local" id="range-start">
              <span style="font-size:12px;color:#dbeafe;">to</span>
              <input type="datetime-local" id="range-end">
              <button class="btn btn-outline" style="padding:5px 10px;font-size:12px;" onclick="refreshHistory()">Apply</button>
            </div>
            <button class="btn-refresh" onclick="refreshHistory()">↻ Refresh Charts</button>
          </div>
        </div>
        <div class="card-body">
          <div class="charts-2col">
            <div class="chart-box">
              <div class="chart-head"><div class="chart-title">3-Phase Voltage</div><div class="chart-sub">Line-to-Line Voltage (V) · AB / BC / CA</div></div>
              <canvas id="chart-voltage" height="170"></canvas>
            </div>
            <div class="chart-box">
              <div class="chart-head"><div class="chart-title">3-Phase Current</div><div class="chart-sub">Phase Current (A) · Phase A / Phase B / Phase C</div></div>
              <canvas id="chart-current" height="170"></canvas>
            </div>
            <div class="chart-box">
              <div class="chart-head"><div class="chart-title">Active Power (kW)</div><div class="chart-sub">Per-Phase Active Power</div></div>
              <canvas id="chart-power" height="160"></canvas>
            </div>
            <div class="chart-box">
              <div class="chart-head"><div class="chart-title">Motor Status History</div><div class="chart-sub">1 = ON · 0 = OFF</div></div>
              <canvas id="chart-motor" height="160"></canvas>
            </div>
            <div class="chart-box">
              <div class="chart-head"><div class="chart-title">Flow Rate (m³/h)</div><div class="chart-sub">Water Flow Telemetry</div></div>
              <canvas id="chart-flow" height="160"></canvas>
            </div>
            <div class="chart-box">
              <div class="chart-head"><div class="chart-title">Power Factor</div><div class="chart-sub">System PF</div></div>
              <canvas id="chart-pf" height="160"></canvas>
            </div>
            <div class="chart-box">
              <div class="chart-head"><div class="chart-title">Temperature (°C)</div><div class="chart-sub">Device Temperature</div></div>
              <canvas id="chart-temp" height="160"></canvas>
            </div>
            <div class="chart-box">
              <div class="chart-head"><div class="chart-title">Energy (kWh)</div><div class="chart-sub">Cumulative Energy</div></div>
              <canvas id="chart-kwh" height="160"></canvas>
            </div>
          </div>
        </div>
      </div>
    </div>

    <!-- VIEW: Command ACK Log -->
    <div class="view-section" data-views="overview acks">
      <div class="card">
        <div class="card-banner navy">
          <div>
            <div class="section-title">Command ACK Log</div>
            <div class="section-sub">Recent command acknowledgements from the device</div>
          </div>
        </div>
        <div style="overflow-x:auto;">
          <table class="ack-table">
            <thead>
              <tr>
                <th>Date &amp; Time</th>
                <th>Packet</th>
                <th>Source</th>
                <th>SeqNo</th>
                <th>Result</th>
              </tr>
            </thead>
            <tbody id="ack-tbody"></tbody>
          </table>
        </div>
      </div>
    </div>

  </div>
</div>

<script>
const initialDevices = {{ initial_devices | tojson | safe if initial_devices else "[]" }};
const initialData = {{ initial_data | tojson | safe if initial_data else "null" }};
const initialThresholds = {{ initial_thresholds | tojson | safe if initial_thresholds else "null" }};
let currentDevice = "{{ initial_device_id or '860710081338181' }}";

function switchView(viewName, btn) {
  document.querySelectorAll(".nav-item").forEach(b => b.classList.remove("active"));
  if (btn) btn.classList.add("active");
  document.querySelectorAll(".view-section").forEach(sec => {
    const views = (sec.getAttribute("data-views") || "").split(" ");
    if (views.includes(viewName)) sec.classList.remove("view-hidden");
    else sec.classList.add("view-hidden");
  });
  document.getElementById("sidebar").classList.remove("open");
}

function renderGauge(elId, val, min, max, color, labelUnit) {
  const el = document.getElementById(elId);
  if (!el) return;
  const num = Number(val);
  if (val == null || isNaN(num)) { el.innerHTML = ""; return; }
  const pct = Math.max(0, Math.min(1, (num - min) / (max - min)));
  const r = 34, cx = 60, cy = 46;
  const circ = Math.PI * r;
  const dash = (pct * circ).toFixed(1);
  el.innerHTML = `
    <svg viewBox="0 0 120 60" style="max-width:130px;">
      <path d="M ${cx-r} ${cy} A ${r} ${r} 0 0 1 ${cx+r} ${cy}" fill="none" stroke="#e2e8f0" stroke-width="8" stroke-linecap="round"/>
      <path d="M ${cx-r} ${cy} A ${r} ${r} 0 0 1 ${cx+r} ${cy}" fill="none" stroke="${color}" stroke-width="8" stroke-linecap="round" stroke-dasharray="${dash} ${circ.toFixed(1)}"/>
      <text x="${cx}" y="${cy-4}" text-anchor="middle" font-size="12" font-weight="700" fill="#0f172a" font-family="JetBrains Mono">${num.toFixed(labelUnit === 'PF' ? 2 : 1)}</text>
      <text x="${cx}" y="${cy+10}" text-anchor="middle" font-size="8" font-weight="600" fill="#64748b">${labelUnit}</text>
    </svg>`;
}

function renderSparkline(elId, values, color) {
  const el = document.getElementById(elId);
  if (!el) return;
  const clean = (values || []).filter(v => v != null && !isNaN(v)).map(Number);
  if (clean.length < 2) {
    el.innerHTML = `<svg viewBox="0 0 200 50"><line x1="0" y1="35" x2="200" y2="35" stroke="${color}" stroke-width="2" stroke-dasharray="4 4" opacity="0.45"/></svg>`;
    return;
  }
  const min = Math.min(...clean), max = Math.max(...clean);
  const span = max - min || 1;
  const pts = clean.map((v, i) => {
    const x = (i / (clean.length - 1)) * 200;
    const y = 42 - ((v - min) / span) * 32;
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  }).join(" ");
  const area = `0,48 ${pts} 200,48`;
  const gid = "g_" + elId;
  el.innerHTML = `
    <svg viewBox="0 0 200 50" preserveAspectRatio="none">
      <defs><linearGradient id="${gid}" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="${color}" stop-opacity="0.28"/><stop offset="100%" stop-color="${color}" stop-opacity="0.02"/></linearGradient></defs>
      <polygon points="${area}" fill="url(#${gid})"/>
      <polyline points="${pts}" fill="none" stroke="${color}" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"/>
    </svg>`;
}

const chartOptions = {
  responsive: true,
  animation: false,
  plugins: {
    legend: {
      labels: { color: "#475569", font: { size: 11, family: "Inter, sans-serif" }, usePointStyle: true, boxWidth: 8 }
    }
  },
  scales: {
    x: { ticks: { color: "#64748b", maxTicksLimit: 6, font: { size: 10 } }, grid: { color: "#f1f5f9" } },
    y: { ticks: { color: "#64748b", font: { size: 10 } }, grid: { color: "#e2e8f0" } }
  }
};

const colors = {
  ab: "#0284c7", bc: "#ef4444", ca: "#16a34a",
  pf: "#7c3aed", temp: "#dc2626", kwh: "#0d9488",
  flow: "#0284c7", motor: "#2563eb"
};

function ds(label, color, data, extra = {}) {
  return {
    label, data, borderColor: color, backgroundColor: "transparent",
    borderWidth: 2, pointRadius: 0, tension: 0.25, ...extra
  };
}

function makeChart(id, datasets, customOpts = {}) {
  const ctx = document.getElementById(id).getContext("2d");
  return new Chart(ctx, {
    type: "line",
    data: { labels: [], datasets },
    options: { ...chartOptions, ...customOpts }
  });
}

let charts = {};

function initCharts() {
  charts.voltage = makeChart("chart-voltage", [ds("AB", colors.ab, []), ds("BC", colors.bc, []), ds("CA", colors.ca, [])]);
  charts.current = makeChart("chart-current", [ds("Phase A", colors.ab, []), ds("Phase B", colors.bc, []), ds("Phase C", colors.ca, [])]);
  charts.power   = makeChart("chart-power",   [ds("AB", colors.ab, []), ds("BC", colors.bc, []), ds("CA", colors.ca, [])]);
  charts.motor   = makeChart("chart-motor", [
    ds("Motor ON (1) / OFF (0)", colors.motor, [], {
      stepped: true, fill: true, backgroundColor: "rgba(37, 99, 235, 0.14)", tension: 0
    })
  ], {
    ...chartOptions,
    scales: {
      ...chartOptions.scales,
      y: { min: 0, max: 1.2, ticks: { stepSize: 1, color: "#64748b", callback: v => v === 1 ? "ON" : (v === 0 ? "OFF" : "") }, grid: { color: "#e2e8f0" } }
    }
  });
  charts.flow = makeChart("chart-flow", [ds("Flow m³/h", colors.flow, [])]);
  charts.pf   = makeChart("chart-pf",   [ds("PF",        colors.pf,   [])]);
  charts.temp = makeChart("chart-temp", [ds("Temp °C",   colors.temp, [])]);
  charts.kwh  = makeChart("chart-kwh",  [ds("kWh",       colors.kwh,  [])]);
}

function updateCharts(history) {
  document.getElementById("history-count").textContent = history.length;
  const labels = history.map(r => new Date(r.received_at).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }));

  function set(chart, ...series) {
    chart.data.labels = labels;
    series.forEach(([idx, vals]) => chart.data.datasets[idx].data = vals);
    chart.update("none");
  }

  set(charts.voltage, [0, history.map(r => r.voltage_ab)], [1, history.map(r => r.voltage_bc)], [2, history.map(r => r.voltage_ca)]);
  set(charts.current,
    [0, history.map(r => (r.current_ab != null && r.current_ab < 1.0 ? 0 : r.current_ab))],
    [1, history.map(r => (r.current_bc != null && r.current_bc < 1.0 ? 0 : r.current_bc))],
    [2, history.map(r => (r.current_ca != null && r.current_ca < 1.0 ? 0 : r.current_ca))]
  );
  set(charts.power,
    [0, history.map(r => (r.current_ab < 1.0 ? 0 : (r.active_power_ab || 0) / 1000))],
    [1, history.map(r => (r.current_bc < 1.0 ? 0 : (r.active_power_bc || 0) / 1000))],
    [2, history.map(r => (r.current_ca < 1.0 ? 0 : (r.active_power_ca || 0) / 1000))]
  );
  set(charts.motor, [0, history.map(r => r.motor_status === 1 ? 1 : 0)]);
  set(charts.flow,  [0, history.map(r => (r.flow_rate != null && r.flow_rate !== -1 ? r.flow_rate : null))]);
  set(charts.pf,    [0, history.map(r => ((r.current_ab < 1.0 && r.current_bc < 1.0 && r.current_ca < 1.0) ? 0 : r.power_factor))]);
  set(charts.temp,  [0, history.map(r => r.temperature)]);
  set(charts.kwh,   [0, history.map(r => r.energy_kwh)]);

  // Update mini sparklines inside KPI cards
  const tail = history.slice(-24);
  renderSparkline("vis-kwh",     tail.map(r => r.energy_kwh), "#10b981");
  renderSparkline("vis-rssi",    tail.map(r => r.rssi), "#06b6d4");
  renderSparkline("vis-flow",    tail.map(r => (r.flow_rate !== -1 ? r.flow_rate : null)), "#2563eb");
  renderSparkline("vis-cumflow", tail.map(r => (r.pos_cum_flow !== -1 ? r.pos_cum_flow : null)), "#6366f1");
  renderSparkline("vis-tts",     tail.map(r => r.time_to_surface), "#0284c7");
}

function fmt(v, dec = 1, unit = "") {
  if (v == null || isNaN(v)) return "—";
  return `${Number(v).toFixed(dec)}${unit ? " " + unit : ""}`;
}

function cleanCurr(v) {
  if (v == null) return 0;
  return v < 1.0 ? 0 : Number(v);
}

function renderInitial() {
  if (initialDevices.length) {
    const sel = document.getElementById("device-select");
    sel.innerHTML = initialDevices.map(id =>
      `<option value="${id}" ${id === currentDevice ? 'selected' : ''}>${id}</option>`
    ).join("");
  }
  document.getElementById("sb-device-id").textContent = currentDevice;
  if (initialData) displayData(initialData);
  if (initialThresholds) displayThresholds(initialThresholds);
}

function displayData(d) {
  const freq = d.frequency != null ? Number(d.frequency).toFixed(1) : "—";
  document.getElementById("val-freq").textContent = freq;
  document.getElementById("analyzer-freq").textContent = freq;
  document.getElementById("an-freq").textContent = freq === "—" ? "—" : `${freq} Hz`;
  renderGauge("vis-freq", d.frequency, 40, 60, "#2563eb", "Hz");

  document.getElementById("val-kwh").textContent  = d.energy_kwh != null ? Number(d.energy_kwh).toFixed(3) : "—";
  document.getElementById("val-temp").textContent = d.temperature != null ? Number(d.temperature).toFixed(0) : "—";
  renderGauge("vis-temp", d.temperature, 0, 100, (d.temperature > 70 ? "#dc2626" : "#f59e0b"), "°C");
  document.getElementById("val-rssi").textContent = d.rssi != null ? d.rssi : "—";

  const ia = cleanCurr(d.current_ab), ib = cleanCurr(d.current_bc), ic = cleanCurr(d.current_ca);
  const allOff = ia === 0 && ib === 0 && ic === 0;
  const pfVal = allOff ? 0 : d.power_factor;
  document.getElementById("val-pf").textContent = pfVal != null ? Number(pfVal).toFixed(2) : "—";
  document.getElementById("an-pf").textContent  = pfVal != null ? Number(pfVal).toFixed(2) : "—";
  renderGauge("vis-pf", pfVal, 0, 1, "#6366f1", "PF");

  const flow = d.flow_rate;
  document.getElementById("val-flow").textContent    = (flow != null && parseFloat(flow) !== -1) ? parseFloat(flow).toFixed(3) : "—";
  const cumflow = d.pos_cum_flow;
  document.getElementById("val-cumflow").textContent = (cumflow != null && parseInt(cumflow) !== -1) ? cumflow : "—";
  document.getElementById("val-tts").textContent     = d.time_to_surface != null ? parseFloat(d.time_to_surface).toFixed(0) : "—";
  document.getElementById("val-meter-date").textContent = d.meter_date || "—";

  // 3-Phase Analyzer Table
  const vab = d.voltage_ab, vbc = d.voltage_bc, vca = d.voltage_ca;
  const vAvg = (vab != null && vbc != null && vca != null) ? (vab + vbc + vca) / 3 : null;
  document.getElementById("an-v-ab").textContent  = fmt(vab, 1, "V");
  document.getElementById("an-v-bc").textContent  = fmt(vbc, 1, "V");
  document.getElementById("an-v-ca").textContent  = fmt(vca, 1, "V");
  document.getElementById("an-v-avg").textContent = fmt(vAvg, 1, "V");

  const iAvg = (ia + ib + ic) / 3;
  document.getElementById("an-i-ab").textContent  = fmt(ia, 2, "A");
  document.getElementById("an-i-bc").textContent  = fmt(ib, 2, "A");
  document.getElementById("an-i-ca").textContent  = fmt(ic, 2, "A");
  document.getElementById("an-i-avg").textContent = fmt(iAvg, 2, "A");

  const pa = (d.active_power_ab || 0) / 1000, pb = (d.active_power_bc || 0) / 1000, pc = (d.active_power_ca || 0) / 1000;
  document.getElementById("an-p-ab").textContent  = fmt(pa, 3, "kW");
  document.getElementById("an-p-bc").textContent  = fmt(pb, 3, "kW");
  document.getElementById("an-p-ca").textContent  = fmt(pc, 3, "kW");
  document.getElementById("an-p-tot").textContent = fmt(pa + pb + pc, 3, "kW");

  const qa = (d.reactive_power_ab || 0) / 1000, qb = (d.reactive_power_bc || 0) / 1000, qc = (d.reactive_power_ca || 0) / 1000;
  document.getElementById("an-q-ab").textContent  = fmt(qa, 3, "kVAR");
  document.getElementById("an-q-bc").textContent  = fmt(qb, 3, "kVAR");
  document.getElementById("an-q-ca").textContent  = fmt(qc, 3, "kVAR");
  document.getElementById("an-q-tot").textContent = fmt(qa + qb + qc, 3, "kVAR");

  const sa = (d.apparent_power_ab || 0) / 1000, sb = (d.apparent_power_bc || 0) / 1000, sc = (d.apparent_power_ca || 0) / 1000;
  document.getElementById("an-s-ab").textContent  = fmt(sa, 3, "kVA");
  document.getElementById("an-s-bc").textContent  = fmt(sb, 3, "kVA");
  document.getElementById("an-s-ca").textContent  = fmt(sc, 3, "kVA");
  document.getElementById("an-s-tot").textContent = fmt(sa + sb + sc, 3, "kVA");

  const faultCard = document.getElementById("card-fault-timer");
  if (d.error_code !== 0 && d.error_code !== 1 && d.fault_timer_sec > 0) {
    faultCard.style.display = "block";
    document.getElementById("val-fault-timer").textContent = d.fault_timer_sec;
  } else {
    faultCard.style.display = "none";
  }

  currentMode = d.mode;
  const motorBadge = document.getElementById("motor-badge");
  if (motorPending && d.motor_status === motorPending.target) {
    motorPending = null;
  }
  if (currentMode !== 1) {
    motorPending = null;
    motorBadge.textContent = d.motor_status === 1 ? "ON" : "OFF";
    motorBadge.className = "badge " + (d.motor_status === 1 ? "badge-on" : "badge-off");
    updateMotorButtons(d.motor_status, null, currentMode);
  } else if (motorPending && Date.now() < motorPending.until) {
    motorBadge.textContent = motorPending.target === 1 ? "STARTING..." : "STOPPING...";
    motorBadge.className = "badge badge-warn";
    updateMotorButtons(d.motor_status, motorPending.target, currentMode);
  } else {
    motorPending = null;
    motorBadge.textContent = d.motor_status === 1 ? "ON" : "OFF";
    motorBadge.className = "badge " + (d.motor_status === 1 ? "badge-on" : "badge-off");
    updateMotorButtons(d.motor_status, null, currentMode);
  }

  const powerBadge = document.getElementById("power-badge");
  powerBadge.textContent = d.power_status === 1 ? "ON" : (d.power_status === 0 ? "OFF" : "—");
  powerBadge.className = "badge " + (d.power_status === 1 ? "badge-on" : "badge-off");

  const modeBadge = document.getElementById("mode-badge");
  const headerModePill = document.getElementById("header-mode-pill");
  if (d.mode === 1) {
    modeBadge.textContent = "AUTO";
    modeBadge.className = "badge badge-on";
    headerModePill.textContent = "AUTO MODE";
    headerModePill.className = "pill pill-mode-auto";
  } else if (d.mode === 0) {
    modeBadge.textContent = "MANUAL";
    modeBadge.className = "badge badge-warn";
    headerModePill.textContent = "MANUAL MODE";
    headerModePill.className = "pill pill-mode-manual";
  } else {
    modeBadge.textContent = "—";
    modeBadge.className = "badge badge-off";
    headerModePill.textContent = "MODE: —";
    headerModePill.className = "pill pill-mode-manual";
  }

  const errEl = document.getElementById("error-display");
  const banner = document.getElementById("error-banner");
  if (d.error_code === 1 || d.error_code === 0) {
    errEl.style.color = "var(--success)";
    errEl.textContent = d.error_msg || "No Fault";
    banner.style.display = "none";
  } else {
    errEl.style.color = "var(--danger)";
    errEl.textContent = `[${d.error_code}] ${d.error_msg || "ERROR"}`;
    banner.style.display = "block";
    banner.textContent = `⚠ Active fault: ${d.error_msg} (code ${d.error_code}) — Send "Reset Error" to clear`;
  }

  const dt = new Date(d.received_at);
  lastDataTimestamp = dt.getTime();
  const diffSec = Math.max(0, Math.floor((Date.now() - dt.getTime()) / 1000));
  const ageText = diffSec < 60 ? `${diffSec}s ago` : (diffSec < 3600 ? `${Math.floor(diffSec / 60)}m ago` : `${Math.floor(diffSec / 3600)}h ago`);
  const timeStr = dt.toLocaleTimeString();
  updatePowerStatusPill();
  document.getElementById("sb-device-id").textContent = d.device_id || currentDevice;
  document.getElementById("bar-device-id").textContent = d.device_id || currentDevice;
  document.getElementById("bar-last-updated").textContent = dt.toLocaleString();
  document.getElementById("bar-age-pill").textContent = ageText;
  document.getElementById("val-last-time").textContent = timeStr;
  document.getElementById("val-last-date").textContent = dt.toLocaleDateString() + ` (${ageText})`;
  document.querySelectorAll(".card-ts").forEach(el => { el.textContent = "🕒 " + timeStr; });
}

function displayThresholds(t) {
  const set = (id, val) => { if (val != null) { const el = document.getElementById(id); if (el) el.value = val; } };
  set("thr-sag", t.thr_sag_voltage);
  set("thr-ov",  t.thr_ovr_voltage);
  set("thr-oc",  t.thr_ovr_crnt);
  set("thr-dry", t.thr_dry_run_crnt);
  set("thr-sht", t.thr_sht_crt_crnt);
  set("thr-lkr", t.thr_lck_rtr_crnt);
  set("thr-uf",  t.thr_und_freq);
  set("thr-of",  t.thr_ovr_freq);
  set("thr-imb", t.thr_imb_pct);
}

async function refreshLatest() {
  try {
    const r = await fetch(`/api/latest?device_id=${currentDevice}`);
    const j = await r.json();
    if (j.ok) displayData(j.data);
  } catch(e) {}
}

function onTimeRangeChange() {
  const val = document.getElementById("time-range").value;
  const customEl = document.getElementById("custom-range");
  if (val === "custom") {
    customEl.style.display = "flex";
    const now = new Date();
    const yesterday = new Date(now.getTime() - 24 * 60 * 60 * 1000);
    const toLocal = dt => new Date(dt.getTime() - dt.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
    if (!document.getElementById("range-start").value) document.getElementById("range-start").value = toLocal(yesterday);
    if (!document.getElementById("range-end").value) document.getElementById("range-end").value = toLocal(now);
  } else {
    customEl.style.display = "none";
    refreshHistory();
  }
}

async function refreshHistory() {
  try {
    const val = document.getElementById("time-range").value;
    let url = `/api/history?device_id=${currentDevice}`;
    if (val === "custom") {
      const s = document.getElementById("range-start").value;
      const e = document.getElementById("range-end").value;
      if (!s || !e) return;
      url += `&start=${encodeURIComponent(new Date(s).toISOString())}&end=${encodeURIComponent(new Date(e).toISOString())}`;
    } else {
      url += `&minutes=${val}`;
    }
    const r = await fetch(url);
    const j = await r.json();
    if (j.ok) updateCharts(j.data);
  } catch(e) {}
}

async function refreshAcks() {
  try {
    const r = await fetch(`/api/acks?device_id=${currentDevice}`);
    const j = await r.json();
    if (!j.ok) return;
    document.getElementById("ack-tbody").innerHTML = j.data.map(row => {
      const source = row.msg_seq_no >= 10000 ? '<span class="src-web">WEB</span>' : '<span class="src-app">APP</span>';
      return `
      <tr>
        <td>${new Date(row.received_at).toLocaleString()}</td>
        <td>${row.packet_name}</td>
        <td>${source}</td>
        <td>${row.msg_seq_no}</td>
        <td class="${row.error_code === 0 ? 'ok-text' : 'err-text'}">${row.error_msg}</td>
      </tr>`;
    }).join("");
  } catch(e) {}
}

async function loadDevices() {
  try {
    const r = await fetch("/api/devices");
    const j = await r.json();
    const sel = document.getElementById("device-select");
    sel.innerHTML = j.data.map(d =>
      `<option value="${d.device_id}" ${d.device_id === currentDevice ? 'selected' : ''}>${d.device_id}</option>`
    ).join("");
  } catch(e) {}
}

function refreshAll() {
  loadDevices();
  refreshLatest();
  refreshHistory();
  refreshAcks();
  refreshThresholds();
}

function setDevice(id) {
  currentDevice = id;
  motorPending = null;
  document.getElementById("sb-device-id").textContent = id;
  const url = new URL(window.location);
  url.searchParams.set('device_id', id);
  window.history.pushState({}, '', url);
  refreshAll();
}

async function sendCmd(packetId, extra, targetStatusId = null, btn = null) {
  let origText = null;
  if (btn) {
    origText = btn.textContent;
    btn.disabled = true;
    btn.classList.add("btn-disabled");
    btn.textContent = "Sending...";
  }
  try {
    const r = await fetch("/api/command", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ device_id: currentDevice, packet_id: packetId, extra: extra, source: "web" })
    });
    const j = await r.json();
    const el = document.getElementById("cmd-result");
    el.style.display = "block";
    el.textContent = j.ok ? `Sent PacketID=${packetId} seqno=${j.seq}` : `Error: ${j.error}`;
    setTimeout(() => el.style.display = "none", 4000);
    if (targetStatusId) {
      const st = document.getElementById(targetStatusId);
      if (st) {
        st.style.color = j.ok ? "var(--success)" : "var(--danger)";
        st.textContent = j.ok ? `✓ Sent (PacketID=${packetId}, SeqNo=${j.seq})` : `✗ Error: ${j.error}`;
        setTimeout(() => { st.textContent = ""; }, 5000);
      }
    }
    setTimeout(refreshAcks, 3000);
  } catch(e) {
    if (targetStatusId) {
      const st = document.getElementById(targetStatusId);
      if (st) {
        st.style.color = "var(--danger)";
        st.textContent = `✗ Request failed`;
        setTimeout(() => { st.textContent = ""; }, 5000);
      }
    }
  } finally {
    if (btn && origText !== null) {
      btn.disabled = false;
      btn.classList.remove("btn-disabled");
      btn.textContent = origText;
    }
  }
}

async function refreshThresholds() {
  try {
    const r = await fetch(`/api/thresholds?device_id=${currentDevice}`);
    const j = await r.json();
    if (j.ok) displayThresholds(j.data);
  } catch(e) {}
}

let motorPending = null;
let currentMode = null;

function updateMotorButtons(s, pendingTarget = null, mode = currentMode) {
  const on = document.getElementById("btn-motor-on");
  const off = document.getElementById("btn-motor-off");
  if (!on || !off) return;
  if (mode !== 1) {
    on.textContent = "MOTOR ON";
    off.textContent = "MOTOR OFF";
    on.classList.add("btn-disabled"); on.disabled = true;
    off.classList.add("btn-disabled"); off.disabled = true;
    return;
  }
  if (pendingTarget === 1) {
    on.classList.add("btn-disabled"); on.disabled = true; on.textContent = "STARTING...";
    off.classList.add("btn-disabled"); off.disabled = true; off.textContent = "MOTOR OFF";
    return;
  }
  if (pendingTarget === 0) {
    on.classList.add("btn-disabled"); on.disabled = true; on.textContent = "MOTOR ON";
    off.classList.add("btn-disabled"); off.disabled = true; off.textContent = "STOPPING...";
    return;
  }
  on.textContent = "MOTOR ON";
  off.textContent = "MOTOR OFF";
  if (s == 1) {
    on.classList.add("btn-disabled"); on.disabled = true;
    off.classList.remove("btn-disabled"); off.disabled = false;
  } else {
    on.classList.remove("btn-disabled"); on.disabled = false;
    off.classList.add("btn-disabled"); off.disabled = true;
  }
}

function motorControl(state) {
  if (currentMode !== 1) return;
  if (motorPending && Date.now() < motorPending.until) return;
  motorPending = { target: state, until: Date.now() + 12000 };
  const motorBadge = document.getElementById("motor-badge");
  motorBadge.textContent = state === 1 ? "STARTING..." : "STOPPING...";
  motorBadge.className = "badge badge-warn";
  updateMotorButtons(state === 1 ? 0 : 1, state, currentMode);
  sendCmd(1, { Motor_Control: state });
  setTimeout(refreshLatest, 5500);
  setTimeout(refreshLatest, 12500);
}

function showTab(id, btn) {
  document.querySelectorAll(".adv-tab-content").forEach(el => el.classList.remove("active"));
  document.querySelectorAll(".adv-tab").forEach(el => el.classList.remove("active"));
  document.getElementById(id).classList.add("active");
  if (btn) btn.classList.add("active");
}

function sendModeControl(btn) {
  sendCmd(5, { Mode: parseInt(document.getElementById("mode-val").value) }, "status-mode", btn);
}

function sendCalibByValue(btn) {
  const extra = {
    Calib_val:     parseInt(document.getElementById("cv-type").value),
    CurrentValue:  parseFloat(document.getElementById("cv-current").value),
    ExpectedValue: parseFloat(document.getElementById("cv-expected").value),
  };
  if (isNaN(extra.CurrentValue) || isNaN(extra.ExpectedValue)) {
    alert("Please enter both Current Value and Expected Value."); return;
  }
  sendCmd(7, extra, "status-calib", btn);
}

function sendThreshold(btn) {
  const g = id => { const v = document.getElementById(id).value; return v === "" ? undefined : parseFloat(v); };
  const extra = {};
  const map = {
    SagVoltage:         g("thr-sag"),
    OverVoltage:        g("thr-ov"),
    OverCurrent:        g("thr-oc"),
    "Under/DryCurrent": g("thr-dry"),
    ShrtCrtCurrent:     g("thr-sht"),
    LockedRtrCrnt:      g("thr-lkr"),
    UndFreq:            g("thr-uf"),
    OvrFreq:            g("thr-of"),
    ImbalanceDtct:      g("thr-imb"),
  };
  for (const [k, v] of Object.entries(map)) { if (v !== undefined) extra[k] = v; }
  if (Object.keys(extra).length === 0) { alert("Please fill in at least one threshold value."); return; }
  sendCmd(3, extra, "status-threshold", btn);
  setTimeout(refreshThresholds, 1500);
  setTimeout(refreshThresholds, 6000);
}

let lastDataTimestamp = null;

function updatePowerStatusPill() {
  const pill = document.getElementById("live-status-pill");
  const textEl = document.getElementById("last-update");
  if (!pill || !textEl) return;
  if (!lastDataTimestamp || ((Date.now() - lastDataTimestamp) / 1000) > 60) {
    pill.className = "pill pill-offline";
    textEl.textContent = lastDataTimestamp
      ? "POWER OFF · " + new Date(lastDataTimestamp).toLocaleTimeString()
      : "POWER OFF";
  } else {
    pill.className = "pill pill-live";
    textEl.textContent = "POWER ON · " + new Date(lastDataTimestamp).toLocaleTimeString();
  }
}

renderInitial();
initCharts();
refreshLatest();
refreshHistory();
refreshAcks();
loadDevices();

setInterval(refreshLatest,       5000);
setInterval(updatePowerStatusPill, 5000);
setInterval(refreshHistory,   30000);
setInterval(refreshAcks,      10000);
setInterval(refreshThresholds, 30000);
</script>
</body>
</html>"""


@app.route("/")
def dashboard():
    devices = []
    latest_data = None
    thresholds = None
    device_id = request.args.get("device_id")

    try:
        conn = get_db()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

        cur.execute("SELECT device_id FROM devices ORDER BY last_seen_at DESC")
        devices = [r["device_id"] for r in cur.fetchall()]

        if not device_id and devices:
            device_id = devices[0]

        if device_id:
            cur.execute("""
                SELECT * FROM heartbeat_readings
                WHERE device_id = %s
                ORDER BY received_at DESC LIMIT 1
            """, (device_id,))
            row = cur.fetchone()
            if row:
                latest_data = dict(row)
                latest_data["received_at"] = latest_data["received_at"].isoformat()

            cur.execute("""
                SELECT * FROM device_thresholds WHERE device_id = %s
            """, (device_id,))
            t_row = cur.fetchone()
            if t_row:
                thresholds = dict(t_row)
                if "updated_at" in thresholds and thresholds["updated_at"]:
                    thresholds["updated_at"] = thresholds["updated_at"].isoformat()

        conn.close()
    except Exception as e:
        print(f"Dashboard init error: {e}")

    return render_template_string(DASHBOARD_HTML,
                                 initial_devices=devices,
                                 initial_device_id=device_id,
                                 initial_data=latest_data,
                                 initial_thresholds=thresholds)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=False)
