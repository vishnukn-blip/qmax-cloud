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
_seq_web = 10000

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
    global _seq_app, _seq_web
    body      = request.json
    device_id = body.get("device_id", "860710081338181")
    packet_id = body.get("packet_id")
    extra     = body.get("extra", {})
    source    = body.get("source", "app")  # Web will explicitly send "web"

    if source == "web":
        _seq_web += 1
        if _seq_web >= 60000:
            _seq_web = 10000
        seq_to_use = _seq_web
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
<title>Qmax Monitor — Electrical &amp; Motor Control</title>
<script src="https://cdnjs.cloudflare.com/ajax/libs/Chart.js/4.4.1/chart.umd.min.js"></script>
<style>
  @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500;600&display=swap');

  :root {
    --bg: #f8fafc;
    --card: #ffffff;
    --card-soft: #f1f5f9;
    --border: #e2e8f0;
    --border-strong: #cbd5e1;
    --primary: #0284c7;
    --primary-soft: #e0f2fe;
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
    --shadow: 0 1px 3px rgba(15, 23, 42, 0.06), 0 1px 2px rgba(15, 23, 42, 0.04);
  }

  * { box-sizing: border-box; margin: 0; padding: 0; }

  body {
    background: linear-gradient(180deg, #eff6ff 0%, #f8fafc 280px, #f8fafc 100%);
    color: var(--text);
    font-family: var(--sans);
    min-height: 100vh;
    line-height: 1.45;
  }

  /* ── Top Header ── */
  header {
    background: linear-gradient(90deg, #ffffff 0%, #eff6ff 100%);
    border-bottom: 2px solid #bfdbfe;
    padding: 14px 28px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 16px;
    flex-wrap: wrap;
    position: sticky;
    top: 0;
    z-index: 30;
    box-shadow: 0 2px 10px rgba(37, 99, 235, 0.08);
  }

  .brand {
    display: flex;
    align-items: center;
    gap: 10px;
  }
  .brand-icon {
    width: 34px; height: 34px;
    border-radius: 9px;
    background: linear-gradient(135deg, #0284c7, #2563eb);
    color: #fff;
    display: flex; align-items: center; justify-content: center;
    font-weight: 700; font-size: 16px;
  }
  .brand-title { font-size: 16px; font-weight: 700; color: var(--text); letter-spacing: -0.01em; }
  .brand-sub { font-size: 11px; color: var(--text2); font-weight: 500; text-transform: uppercase; letter-spacing: 0.06em; }

  .header-controls {
    display: flex;
    align-items: center;
    gap: 12px;
    flex-wrap: wrap;
  }

  .device-picker {
    display: flex;
    align-items: center;
    gap: 8px;
    background: var(--bg);
    border: 1px solid var(--border-strong);
    border-radius: 8px;
    padding: 5px 10px;
  }
  .device-picker label {
    font-size: 12px;
    font-weight: 600;
    color: var(--primary);
    white-space: nowrap;
  }
  select {
    background: var(--card);
    color: var(--text);
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 6px 10px;
    font-family: var(--mono);
    font-size: 13px;
    font-weight: 500;
    cursor: pointer;
    outline: none;
  }
  select:focus { border-color: var(--primary); }

  .pill {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    padding: 6px 12px;
    border-radius: 999px;
    font-size: 12px;
    font-weight: 600;
    border: 1px solid transparent;
  }
  .pill-live { background: var(--success-soft); color: #15803d; border-color: #bbf7d0; }
  .pill-mode-auto { background: var(--primary-soft); color: #0369a1; border-color: #bae6fd; }
  .pill-mode-manual { background: var(--warn-soft); color: #b45309; border-color: #fde68a; }
  .live-dot { width: 7px; height: 7px; border-radius: 50%; background: var(--success); animation: pulse 2s infinite; }
  @keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.35; } }

  .btn-refresh {
    background: var(--card);
    border: 1px solid var(--border-strong);
    color: var(--text);
    padding: 6px 12px;
    border-radius: 8px;
    font-size: 12px;
    font-weight: 600;
    cursor: pointer;
    transition: background 0.15s;
  }
  .btn-refresh:hover { background: var(--card-soft); }

  /* ── Layout ── */
  .main {
    max-width: 1440px;
    margin: 0 auto;
    padding: 22px 28px 40px;
    display: flex;
    flex-direction: column;
    gap: 20px;
  }

  .card {
    background: var(--card);
    border: 1px solid #dbeafe;
    border-radius: 14px;
    padding: 0;
    overflow: hidden;
    box-shadow: 0 4px 14px rgba(37, 99, 235, 0.06);
  }
  .card-banner {
    background: linear-gradient(90deg, #1d4ed8 0%, #0284c7 100%);
    color: #ffffff;
    padding: 13px 20px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    flex-wrap: wrap;
  }
  .card-banner.teal { background: linear-gradient(90deg, #0369a1 0%, #0d9488 100%); }
  .card-banner.slate { background: linear-gradient(90deg, #1e40af 0%, #2563eb 100%); }
  .card-banner .section-title { color: #ffffff; font-size: 15px; font-weight: 700; }
  .card-banner .section-sub { color: #dbeafe; font-size: 12px; margin-top: 1px; }
  .card-body { padding: 18px 22px; }

  .last-seen-bar {
    background: linear-gradient(90deg, #eff6ff 0%, #ffffff 100%);
    border: 1px solid #bfdbfe;
    border-left: 4px solid #2563eb;
    border-radius: 12px;
    padding: 12px 18px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 14px;
    flex-wrap: wrap;
    box-shadow: 0 2px 8px rgba(37, 99, 235, 0.05);
  }
  .last-seen-item { display: flex; align-items: center; gap: 8px; font-size: 13px; color: var(--text); }
  .last-seen-label { font-size: 11px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.05em; color: #1d4ed8; }
  .last-seen-val { font-family: var(--mono); font-weight: 600; color: var(--text); }

  .error-banner {
    background: var(--danger-soft);
    border: 1px solid #fecaca;
    color: #991b1b;
    border-radius: 10px;
    padding: 12px 16px;
    font-size: 13px;
    font-weight: 600;
    display: none;
  }

  /* ── Control & Status Row ── */
  .top-grid {
    display: grid;
    grid-template-columns: 1.3fr 1fr;
    gap: 16px;
  }
  @media (max-width: 960px) { .top-grid { grid-template-columns: 1fr; } }

  .section-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    flex-wrap: wrap;
    margin-bottom: 14px;
  }
  .section-title {
    font-size: 15px;
    font-weight: 700;
    color: var(--text);
    display: flex;
    align-items: center;
    gap: 8px;
  }
  .section-sub {
    font-size: 12px;
    color: var(--text2);
    margin-top: 2px;
  }

  .motor-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 18px;
    flex-wrap: wrap;
  }

  .status-badges {
    display: flex;
    align-items: center;
    gap: 20px;
    flex-wrap: wrap;
  }
  .mini-label {
    font-size: 11px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--text2);
    margin-bottom: 6px;
  }
  .badge {
    display: inline-flex;
    align-items: center;
    padding: 5px 14px;
    border-radius: 8px;
    font-family: var(--mono);
    font-size: 14px;
    font-weight: 700;
  }
  .badge-on { background: var(--success-soft); color: #15803d; border: 1px solid #86efac; }
  .badge-off { background: var(--card-soft); color: var(--text2); border: 1px solid var(--border-strong); }
  .badge-warn { background: var(--warn-soft); color: #b45309; border: 1px solid #fcd34d; }

  .btn-group { display: flex; gap: 10px; flex-wrap: wrap; }
  .btn {
    border: none;
    border-radius: 8px;
    padding: 9px 18px;
    font-family: var(--sans);
    font-size: 13px;
    font-weight: 700;
    cursor: pointer;
    transition: opacity 0.15s, transform 0.1s;
  }
  .btn:active { transform: scale(0.98); }
  .btn-on { background: var(--success); color: #fff; }
  .btn-off { background: var(--danger); color: #fff; }
  .btn-disabled { background: #e2e8f0 !important; color: #94a3b8 !important; cursor: not-allowed !important; }
  .btn-cmd { background: var(--primary); color: #fff; }
  .btn-outline { background: var(--card); color: var(--text); border: 1px solid var(--border-strong); }
  .btn-outline:hover { background: var(--card-soft); }

  .cmd-result {
    font-family: var(--mono);
    font-size: 12px;
    color: var(--primary);
    background: var(--primary-soft);
    padding: 6px 10px;
    border-radius: 6px;
    margin-top: 10px;
    display: none;
  }

  /* ── Non-Phase KPI Grid ── */
  .kpi-grid {
    display: grid;
    grid-template-columns: repeat(5, 1fr);
    gap: 12px;
  }
  @media (max-width: 1100px) { .kpi-grid { grid-template-columns: repeat(3, 1fr); } }
  @media (max-width: 680px) { .kpi-grid { grid-template-columns: repeat(2, 1fr); } }
  .kpi-card {
    background: linear-gradient(180deg, #ffffff 0%, #f8fbff 100%);
    border: 1px solid #dbeafe;
    border-top: 3px solid #2563eb;
    border-radius: 12px;
    padding: 14px 16px;
    box-shadow: 0 2px 8px rgba(37, 99, 235, 0.05);
    transition: transform 0.15s ease, box-shadow 0.15s ease;
  }
  .kpi-card:hover {
    transform: translateY(-2px);
    box-shadow: 0 6px 16px rgba(37, 99, 235, 0.10);
  }
  .kpi-card.accent-cyan { border-top-color: #0284c7; }
  .kpi-card.accent-indigo { border-top-color: #4f46e5; }
  .kpi-card.danger { border-color: #fca5a5; border-top-color: #dc2626; background: #fef2f2; }
  .kpi-label { font-size: 11px; font-weight: 700; color: #1e40af; text-transform: uppercase; letter-spacing: 0.04em; }
  .kpi-val { font-family: var(--mono); font-size: 20px; font-weight: 700; color: var(--text); margin: 5px 0 2px; }
  .kpi-unit { font-size: 11px; color: var(--text2); }

  /* ── 3-Phase Parameter Analyzer Table ── */
  .analyzer-table {
    width: 100%;
    border-collapse: collapse;
    font-size: 13px;
  }
  .analyzer-table th {
    text-align: left;
    padding: 11px 14px;
    font-size: 11px;
    font-weight: 700;
    color: var(--text2);
    text-transform: uppercase;
    letter-spacing: 0.05em;
    border-bottom: 1px solid var(--border);
    background: var(--bg);
  }
  .analyzer-table th:last-child { color: var(--primary); }
  .analyzer-table td {
    padding: 12px 14px;
    border-bottom: 1px solid var(--border);
    font-family: var(--mono);
    font-size: 13px;
    color: var(--text);
  }
  .analyzer-table td:first-child {
    font-family: var(--sans);
    font-weight: 600;
    color: var(--text);
  }
  .analyzer-table td:last-child {
    font-weight: 700;
    color: var(--primary);
    background: #f0f9ff;
  }
  .analyzer-table tr:last-child td { border-bottom: none; }
  .analyzer-table tbody tr:hover td { background: #f8fafc; }
  .analyzer-table tbody tr:hover td:last-child { background: #e0f2fe; }

  .freq-pill {
    background: var(--warn-soft);
    color: #92400e;
    border: 1px solid #fde68a;
    padding: 5px 12px;
    border-radius: 999px;
    font-family: var(--mono);
    font-size: 12px;
    font-weight: 600;
  }

  /* ── Electrical History & Charts ── */
  .history-toolbar {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    flex-wrap: wrap;
    margin-bottom: 16px;
  }
  .range-controls {
    display: flex;
    align-items: center;
    gap: 10px;
    flex-wrap: wrap;
  }
  .custom-range {
    display: none;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
  }
  .custom-range input {
    border: 1px solid var(--border-strong);
    border-radius: 6px;
    padding: 5px 8px;
    font-family: var(--mono);
    font-size: 12px;
    color: var(--text);
    background: var(--card);
  }

  .charts-2col {
    display: grid;
    grid-template-columns: repeat(2, 1fr);
    gap: 16px;
  }
  @media (max-width: 960px) { .charts-2col { grid-template-columns: 1fr; } }

  .chart-box {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 16px 18px;
  }
  .chart-head { margin-bottom: 10px; }
  .chart-title { font-size: 14px; font-weight: 700; color: var(--text); }
  .chart-sub { font-size: 11px; color: var(--text2); text-transform: uppercase; letter-spacing: 0.04em; }

  /* ── Advanced Commands ── */
  .adv-tabs { display: flex; gap: 8px; margin-bottom: 16px; flex-wrap: wrap; }
  .adv-tab {
    background: var(--bg);
    border: 1px solid var(--border);
    color: var(--text2);
    border-radius: 8px;
    padding: 7px 14px;
    font-size: 13px;
    font-weight: 600;
    cursor: pointer;
  }
  .adv-tab.active {
    background: var(--primary);
    border-color: var(--primary);
    color: #fff;
  }
  .adv-tab-content { display: none; }
  .adv-tab-content.active { display: block; }
  .adv-desc { font-size: 12px; color: var(--text2); margin-bottom: 12px; }
  .adv-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(240px, 1fr)); gap: 14px; }
  .adv-group { background: var(--bg); border: 1px solid var(--border); border-radius: 8px; padding: 14px; }
  .adv-group-title { font-size: 12px; font-weight: 700; color: var(--primary); text-transform: uppercase; margin-bottom: 10px; }
  .adv-row { display: flex; align-items: center; gap: 10px; margin-bottom: 8px; flex-wrap: wrap; }
  .adv-label { font-size: 12px; font-weight: 500; color: var(--text2); min-width: 130px; }
  .adv-input {
    background: var(--card);
    border: 1px solid var(--border-strong);
    color: var(--text);
    border-radius: 6px;
    padding: 6px 10px;
    font-family: var(--mono);
    font-size: 13px;
    width: 140px;
  }

  /* ── ACK Table ── */
  .ack-table { width: 100%; border-collapse: collapse; font-size: 13px; }
  .ack-table th {
    text-align: left; padding: 10px 12px; font-size: 11px; font-weight: 700;
    color: var(--text2); text-transform: uppercase; border-bottom: 1px solid var(--border); background: var(--bg);
  }
  .ack-table td { padding: 10px 12px; border-bottom: 1px solid var(--border); font-family: var(--mono); font-size: 12px; }
  .ack-table tr:last-child td { border-bottom: none; }
  .ok-text { color: var(--success); font-weight: 600; }
  .err-text { color: var(--danger); font-weight: 600; }
  .src-web { color: var(--primary); font-weight: 700; }
  .src-app { color: var(--text2); font-weight: 600; }
</style>
</head>
<body>

<header>
  <div class="brand">
    <div class="brand-icon">Q</div>
    <div>
      <div class="brand-title">Qmax Motor Monitor</div>
      <div class="brand-sub">3-Phase Electrical &amp; Flow Control Center</div>
    </div>
  </div>
  <div class="header-controls">
    <div class="device-picker">
      <label for="device-select">Device ID</label>
      <select id="device-select" onchange="setDevice(this.value)"></select>
    </div>
    <span class="pill pill-mode-manual" id="header-mode-pill">MODE: —</span>
    <span class="pill pill-live"><span class="live-dot"></span><span id="last-update">Live</span></span>
    <button class="btn-refresh" onclick="refreshAll()">↻ Refresh</button>
  </div>
</header>

<div class="main">

  <div class="error-banner" id="error-banner"></div>

  <!-- Device Last Updated Telemetry Bar -->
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
    <div class="last-seen-item">
      <span class="last-seen-label">Device Timestamp:</span>
      <span class="last-seen-val" id="bar-dev-ts">—</span>
    </div>
  </div>

  <!-- Motor Control & System Faults -->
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
        <button class="btn btn-cmd" onclick="sendModeControl()">Send Mode Control</button>
      </div>
    </div>

    <div class="adv-tab-content" id="tab-calib-val">
      <div class="adv-desc">PacketID 7 — Auto-calibrates by comparing measured vs expected values.</div>
      <div class="adv-row">
        <label class="adv-label">Calib Type</label>
        <select id="cv-type">
          <option value="0">Voltage</option>
          <option value="1">Current</option>
        </select>
      </div>
      <div class="adv-row">
        <label class="adv-label">Current Value</label>
        <input class="adv-input" id="cv-current" type="number" step="0.001" placeholder="Measured reading">
      </div>
      <div class="adv-row">
        <label class="adv-label">Expected Value</label>
        <input class="adv-input" id="cv-expected" type="number" step="0.001" placeholder="True/reference value">
      </div>
      <div class="adv-row" style="margin-top:10px;">
        <button class="btn btn-cmd" onclick="sendCalibByValue()">Send Calibrate by Value</button>
      </div>
    </div>

    <div class="adv-tab-content" id="tab-threshold">
      <div class="adv-desc">PacketID 3 — Saves protection thresholds to device flash.</div>
      <div class="adv-grid">
        <div class="adv-group"><div class="adv-group-title">Voltage</div>
          <div class="adv-row"><label class="adv-label">Sag Voltage (V)</label><input class="adv-input" id="thr-sag" type="number" placeholder="150–400"></div>
          <div class="adv-row"><label class="adv-label">Over Voltage (V)</label><input class="adv-input" id="thr-ov" type="number" placeholder="400–490"></div>
        </div>
        <div class="adv-group"><div class="adv-group-title">Current</div>
          <div class="adv-row"><label class="adv-label">Over Current (A)</label><input class="adv-input" id="thr-oc" type="number" step="0.1" placeholder="1–50"></div>
          <div class="adv-row"><label class="adv-label">Under/Dry Run (A)</label><input class="adv-input" id="thr-dry" type="number" step="0.1" placeholder="1–50"></div>
          <div class="adv-row"><label class="adv-label">Short Circuit (A)</label><input class="adv-input" id="thr-sht" type="number" step="0.1" placeholder="1–100"></div>
          <div class="adv-row"><label class="adv-label">Locked Rotor (A)</label><input class="adv-input" id="thr-lkr" type="number" step="0.1" placeholder="1–100"></div>
        </div>
        <div class="adv-group"><div class="adv-group-title">Frequency &amp; Imbalance</div>
          <div class="adv-row"><label class="adv-label">Under Freq (Hz)</label><input class="adv-input" id="thr-uf" type="number" step="0.1" placeholder="40–60"></div>
          <div class="adv-row"><label class="adv-label">Over Freq (Hz)</label><input class="adv-input" id="thr-of" type="number" step="0.1" placeholder="50–70"></div>
          <div class="adv-row"><label class="adv-label">Imbalance %</label><input class="adv-input" id="thr-imb" type="number" placeholder="1–100"></div>
        </div>
      </div>
      <div class="adv-row" style="margin-top:12px;">
        <button class="btn btn-cmd" onclick="sendThreshold()">Send Threshold Setting</button>
      </div>
    </div>
    </div>
  </div>

  <!-- Non-Phase Parameters Strip (2 x 5 balanced grid) -->
  <div class="kpi-grid">
    <div class="kpi-card">
      <div class="kpi-label">Frequency</div>
      <div class="kpi-val" id="val-freq">—</div>
      <div class="kpi-unit">Hz</div>
    </div>
    <div class="kpi-card accent-cyan">
      <div class="kpi-label">Energy</div>
      <div class="kpi-val" id="val-kwh">—</div>
      <div class="kpi-unit">kWh</div>
    </div>
    <div class="kpi-card accent-indigo">
      <div class="kpi-label">Power Factor</div>
      <div class="kpi-val" id="val-pf">—</div>
      <div class="kpi-unit">PF</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Temperature</div>
      <div class="kpi-val" id="val-temp">—</div>
      <div class="kpi-unit">°C</div>
    </div>
    <div class="kpi-card accent-cyan">
      <div class="kpi-label">RSSI</div>
      <div class="kpi-val" id="val-rssi">—</div>
      <div class="kpi-unit">dBm / signal</div>
    </div>
    <div class="kpi-card accent-indigo">
      <div class="kpi-label">Flow Rate</div>
      <div class="kpi-val" id="val-flow">—</div>
      <div class="kpi-unit">m³/h</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Cumulative Flow</div>
      <div class="kpi-val" id="val-cumflow">—</div>
      <div class="kpi-unit">m³</div>
    </div>
    <div class="kpi-card accent-cyan">
      <div class="kpi-label">Time to Surface</div>
      <div class="kpi-val" id="val-tts">—</div>
      <div class="kpi-unit">Seconds</div>
    </div>
    <div class="kpi-card accent-indigo">
      <div class="kpi-label">Meter Date</div>
      <div class="kpi-val" id="val-meter-date" style="font-size:15px;">—</div>
      <div class="kpi-unit">Device Meter Clock</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Last Updated</div>
      <div class="kpi-val" id="val-last-time" style="font-size:15px;">—</div>
      <div class="kpi-unit" id="val-last-date">—</div>
    </div>
  </div>

  <!-- 3-Phase Parameter Analyzer -->
  <div class="card">
    <div class="card-banner slate">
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
          <tr>
            <td>Voltage LL (Line-to-Line)</td>
            <td id="an-v-ab">—</td>
            <td id="an-v-bc">—</td>
            <td id="an-v-ca">—</td>
            <td id="an-v-avg">—</td>
          </tr>
          <tr>
            <td>Current (Phase Currents)</td>
            <td id="an-i-ab">—</td>
            <td id="an-i-bc">—</td>
            <td id="an-i-ca">—</td>
            <td id="an-i-avg">—</td>
          </tr>
          <tr>
            <td>Active Power</td>
            <td id="an-p-ab">—</td>
            <td id="an-p-bc">—</td>
            <td id="an-p-ca">—</td>
            <td id="an-p-tot">—</td>
          </tr>
          <tr>
            <td>Reactive Power</td>
            <td id="an-q-ab">—</td>
            <td id="an-q-bc">—</td>
            <td id="an-q-ca">—</td>
            <td id="an-q-tot">—</td>
          </tr>
          <tr>
            <td>Apparent Power</td>
            <td id="an-s-ab">—</td>
            <td id="an-s-bc">—</td>
            <td id="an-s-ca">—</td>
            <td id="an-s-tot">—</td>
          </tr>
          <tr>
            <td>Power Factor</td>
            <td>—</td>
            <td>—</td>
            <td>—</td>
            <td id="an-pf">—</td>
          </tr>
          <tr>
            <td>Grid Frequency</td>
            <td>—</td>
            <td>—</td>
            <td>—</td>
            <td id="an-freq">—</td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>

  <!-- Electrical History with Time Range Dropdown -->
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
          <button class="btn btn-outline" style="padding:6px 12px;font-size:12px;" onclick="refreshHistory()">Apply</button>
        </div>
        <button class="btn-refresh" onclick="refreshHistory()">↻ Refresh Charts</button>
      </div>
    </div>
    <div class="card-body">

    <div class="charts-2col">
      <div class="chart-box">
        <div class="chart-head">
          <div class="chart-title">3-Phase Voltage</div>
          <div class="chart-sub">Line-to-Line Voltage (V) · AB / BC / CA</div>
        </div>
        <canvas id="chart-voltage" height="170"></canvas>
      </div>
      <div class="chart-box">
        <div class="chart-head">
          <div class="chart-title">3-Phase Current</div>
          <div class="chart-sub">Phase Current (A) · Phase A / Phase B / Phase C</div>
        </div>
        <canvas id="chart-current" height="170"></canvas>
      </div>
      <div class="chart-box">
        <div class="chart-head">
          <div class="chart-title">Active Power (kW)</div>
          <div class="chart-sub">Per-Phase Active Power</div>
        </div>
        <canvas id="chart-power" height="160"></canvas>
      </div>
      <div class="chart-box">
        <div class="chart-head">
          <div class="chart-title">Motor Status History</div>
          <div class="chart-sub">1 = ON · 0 = OFF</div>
        </div>
        <canvas id="chart-motor" height="160"></canvas>
      </div>
      <div class="chart-box">
        <div class="chart-head">
          <div class="chart-title">Flow Rate (m³/h)</div>
          <div class="chart-sub">Water Flow Telemetry</div>
        </div>
        <canvas id="chart-flow" height="160"></canvas>
      </div>
      <div class="chart-box">
        <div class="chart-head">
          <div class="chart-title">Power Factor</div>
          <div class="chart-sub">System PF</div>
        </div>
        <canvas id="chart-pf" height="160"></canvas>
      </div>
      <div class="chart-box">
        <div class="chart-head">
          <div class="chart-title">Temperature (°C)</div>
          <div class="chart-sub">Device Temperature</div>
        </div>
        <canvas id="chart-temp" height="160"></canvas>
      </div>
      <div class="chart-box">
        <div class="chart-head">
          <div class="chart-title">Energy (kWh)</div>
          <div class="chart-sub">Cumulative Energy</div>
        </div>
        <canvas id="chart-kwh" height="160"></canvas>
      </div>
    </div>
    </div>
  </div>

  <!-- Command ACK log -->
  <div class="card">
    <div class="card-banner slate">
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

<script>
const initialDevices = {{ initial_devices | tojson | safe if initial_devices else "[]" }};
const initialData = {{ initial_data | tojson | safe if initial_data else "null" }};
const initialThresholds = {{ initial_thresholds | tojson | safe if initial_thresholds else "null" }};
let currentDevice = "{{ initial_device_id or '860710081338181' }}";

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
  charts.voltage = makeChart("chart-voltage", [
    ds("AB", colors.ab, []), ds("BC", colors.bc, []), ds("CA", colors.ca, [])
  ]);
  charts.current = makeChart("chart-current", [
    ds("Phase A", colors.ab, []), ds("Phase B", colors.bc, []), ds("Phase C", colors.ca, [])
  ]);
  charts.power = makeChart("chart-power", [
    ds("AB", colors.ab, []), ds("BC", colors.bc, []), ds("CA", colors.ca, [])
  ]);
  charts.motor = makeChart("chart-motor", [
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
  const labels = history.map(r => {
    const d = new Date(r.received_at);
    return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  });

  function set(chart, ...series) {
    chart.data.labels = labels;
    series.forEach(([idx, vals]) => chart.data.datasets[idx].data = vals);
    chart.update("none");
  }

  set(charts.voltage,
    [0, history.map(r => r.voltage_ab)],
    [1, history.map(r => r.voltage_bc)],
    [2, history.map(r => r.voltage_ca)]
  );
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
  set(charts.pf,    [0, history.map(r => {
    const allOff = (r.current_ab < 1.0) && (r.current_bc < 1.0) && (r.current_ca < 1.0);
    return allOff ? 0 : r.power_factor;
  })]);
  set(charts.temp,  [0, history.map(r => r.temperature)]);
  set(charts.kwh,   [0, history.map(r => r.energy_kwh)]);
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
  if (initialData) displayData(initialData);
  if (initialThresholds) displayThresholds(initialThresholds);
}

function displayData(d) {
  const freq = d.frequency != null ? Number(d.frequency).toFixed(1) : "—";
  document.getElementById("val-freq").textContent = freq;
  document.getElementById("analyzer-freq").textContent = freq;
  document.getElementById("an-freq").textContent = freq === "—" ? "—" : `${freq} Hz`;

  document.getElementById("val-kwh").textContent  = d.energy_kwh != null ? Number(d.energy_kwh).toFixed(3) : "—";
  document.getElementById("val-temp").textContent = d.temperature != null ? Number(d.temperature).toFixed(0) : "—";
  document.getElementById("val-rssi").textContent = d.rssi != null ? d.rssi : "—";

  const ia = cleanCurr(d.current_ab), ib = cleanCurr(d.current_bc), ic = cleanCurr(d.current_ca);
  const allOff = ia === 0 && ib === 0 && ic === 0;
  const pfVal = allOff ? 0 : d.power_factor;
  document.getElementById("val-pf").textContent = pfVal != null ? Number(pfVal).toFixed(2) : "—";
  document.getElementById("an-pf").textContent  = pfVal != null ? Number(pfVal).toFixed(2) : "—";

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

  // Fault timer
  const faultCard = document.getElementById("card-fault-timer");
  if (d.error_code !== 0 && d.error_code !== 1 && d.fault_timer_sec > 0) {
    faultCard.style.display = "block";
    document.getElementById("val-fault-timer").textContent = d.fault_timer_sec;
  } else {
    faultCard.style.display = "none";
  }

  // Badges
  const motorBadge = document.getElementById("motor-badge");
  motorBadge.textContent = d.motor_status === 1 ? "ON" : "OFF";
  motorBadge.className = "badge " + (d.motor_status === 1 ? "badge-on" : "badge-off");
  updateMotorButtons(d.motor_status);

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
  const diffSec = Math.max(0, Math.floor((Date.now() - dt.getTime()) / 1000));
  const ageText = diffSec < 60 ? `${diffSec}s ago` : (diffSec < 3600 ? `${Math.floor(diffSec / 60)}m ago` : `${Math.floor(diffSec / 3600)}h ago`);
  document.getElementById("last-update").textContent = "Live · " + dt.toLocaleTimeString();
  document.getElementById("bar-device-id").textContent = d.device_id || currentDevice;
  document.getElementById("bar-last-updated").textContent = dt.toLocaleString();
  document.getElementById("bar-age-pill").textContent = ageText;
  document.getElementById("bar-dev-ts").textContent = d.device_timestamp || "—";
  document.getElementById("val-last-time").textContent = dt.toLocaleTimeString();
  document.getElementById("val-last-date").textContent = dt.toLocaleDateString() + ` (${ageText})`;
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
  const url = new URL(window.location);
  url.searchParams.set('device_id', id);
  window.history.pushState({}, '', url);
  refreshAll();
}

async function sendCmd(packetId, extra) {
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
    setTimeout(refreshAcks, 3000);
  } catch(e) {}
}

async function refreshThresholds() {
  try {
    const r = await fetch(`/api/thresholds?device_id=${currentDevice}`);
    const j = await r.json();
    if (j.ok) displayThresholds(j.data);
  } catch(e) {}
}

function updateMotorButtons(s) {
  const on = document.getElementById("btn-motor-on");
  const off = document.getElementById("btn-motor-off");
  if (!on || !off) return;
  if (s == 1) {
    on.classList.add("btn-disabled");
    off.classList.remove("btn-disabled");
  } else {
    on.classList.remove("btn-disabled");
    off.classList.add("btn-disabled");
  }
}

function motorControl(state) { sendCmd(1, { Motor_Control: state }); }

function showTab(id, btn) {
  document.querySelectorAll(".adv-tab-content").forEach(el => el.classList.remove("active"));
  document.querySelectorAll(".adv-tab").forEach(el => el.classList.remove("active"));
  document.getElementById(id).classList.add("active");
  if (btn) btn.classList.add("active");
}

function sendModeControl() {
  sendCmd(5, { Mode: parseInt(document.getElementById("mode-val").value) });
}

function sendCalibByValue() {
  const extra = {
    Calib_val:     parseInt(document.getElementById("cv-type").value),
    CurrentValue:  parseFloat(document.getElementById("cv-current").value),
    ExpectedValue: parseFloat(document.getElementById("cv-expected").value),
  };
  if (isNaN(extra.CurrentValue) || isNaN(extra.ExpectedValue)) {
    alert("Please enter both Current Value and Expected Value."); return;
  }
  sendCmd(7, extra);
}

function sendThreshold() {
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
  sendCmd(3, extra);
  setTimeout(refreshThresholds, 1500);
  setTimeout(refreshThresholds, 6000);
}

renderInitial();
initCharts();
refreshLatest();
refreshHistory();
refreshAcks();
loadDevices();

setInterval(refreshLatest,     5000);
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
