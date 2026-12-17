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

# ── API: history for charts (last N minutes) ──────────────────────────────
@app.route("/api/history")
def api_history():
    device_id = request.args.get("device_id", "860710081338181")
    minutes   = int(request.args.get("minutes", "30"))
    try:
        conn = get_db()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT received_at, voltage_ab, voltage_bc, voltage_ca,
                   current_ab, current_bc, current_ca,
                   active_power_ab, active_power_bc, active_power_ca,
                   frequency, energy_kwh, temperature, power_factor,
                   rssi, error_code, motor_status, power_status,
                   flow_rate, pos_cum_flow, meter_date, fault_timer_sec
            FROM heartbeat_readings
            WHERE device_id = %s
              AND received_at > NOW() - INTERVAL '%s minutes'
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
                       flow_rate, pos_cum_flow, meter_date,time_to_surface, fault_timer_sec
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
                       flow_rate, pos_cum_flow, meter_date,time_to_surface, fault_timer_sec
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
<title>Qmax Motor Monitor</title>
<script src="https://cdnjs.cloudflare.com/ajax/libs/Chart.js/4.4.1/chart.umd.min.js"></script>
<style>
  @import url('https://fonts.googleapis.com/css2?family=Share+Tech+Mono&family=Rajdhani:wght@400;500;600;700&display=swap');

  :root {
    --bg: #0a0e1a;
    --bg2: #111827;
    --bg3: #1a2235;
    --border: #1e3a5f;
    --accent: #00d4ff;
    --accent2: #00ff9d;
    --warn: #ffb800;
    --danger: #ff3b5c;
    --text: #c8d8f0;
    --text2: #6b8aaa;
    --mono: 'Share Tech Mono', monospace;
    --sans: 'Rajdhani', sans-serif;
  }

  * { box-sizing: border-box; margin: 0; padding: 0; }

  body {
    background: var(--bg);
    color: var(--text);
    font-family: var(--sans);
    font-size: 15px;
    min-height: 100vh;
  }

  header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 14px 28px;
    border-bottom: 1px solid var(--border);
    background: var(--bg2);
  }

  .logo {
    font-family: var(--mono);
    font-size: 18px;
    color: var(--accent);
    letter-spacing: 3px;
    text-transform: uppercase;
  }

  .live-dot {
    width: 8px; height: 8px;
    border-radius: 50%;
    background: var(--accent2);
    display: inline-block;
    margin-right: 8px;
    animation: pulse 1.5s ease-in-out infinite;
  }

  @keyframes pulse {
    0%, 100% { opacity: 1; box-shadow: 0 0 0 0 rgba(0,255,157,0.4); }
    50%       { opacity: 0.6; box-shadow: 0 0 0 6px rgba(0,255,157,0); }
  }

  .header-right {
    display: flex;
    align-items: center;
    gap: 20px;
    font-family: var(--mono);
    font-size: 12px;
    color: var(--text2);
  }

  #device-select {
    background: var(--bg3);
    border: 1px solid var(--border);
    color: var(--accent);
    font-family: var(--mono);
    font-size: 12px;
    padding: 4px 8px;
    border-radius: 4px;
    cursor: pointer;
  }

  .main { padding: 20px 28px; }

  /* ── Status strip ── */
  .status-strip {
    display: grid;
    grid-template-columns: repeat(6, 1fr);
    gap: 12px;
    margin-bottom: 20px;
  }

  .stat-card {
    background: var(--bg2);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 14px 16px;
    position: relative;
    overflow: hidden;
  }

  .stat-card::before {
    content: '';
    position: absolute;
    top: 0; left: 0; right: 0;
    height: 2px;
    background: var(--accent);
  }

  .stat-card.warn::before  { background: var(--warn); }
  .stat-card.danger::before { background: var(--danger); }
  .stat-card.ok::before    { background: var(--accent2); }

  .stat-label {
    font-size: 11px;
    color: var(--text2);
    text-transform: uppercase;
    letter-spacing: 1px;
    margin-bottom: 6px;
  }

  .stat-value {
    font-family: var(--mono);
    font-size: 22px;
    color: var(--text);
    line-height: 1;
  }

  .stat-unit {
    font-size: 11px;
    color: var(--text2);
    margin-top: 3px;
  }

  /* ── Motor control ── */
  .motor-section {
    background: var(--bg2);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 20px 24px;
    margin-bottom: 20px;
    display: flex;
    align-items: center;
    gap: 32px;
  }

  .motor-label {
    font-size: 13px;
    color: var(--text2);
    text-transform: uppercase;
    letter-spacing: 2px;
    margin-bottom: 6px;
  }

  .motor-status-badge {
    font-family: var(--mono);
    font-size: 20px;
    font-weight: 700;
    padding: 6px 20px;
    border-radius: 4px;
    border: 1px solid;
  }

  .motor-on  { color: var(--accent2); border-color: var(--accent2); background: rgba(0,255,157,0.08); }
  .motor-off { color: var(--text2);   border-color: var(--border);   background: transparent; }

  .btn {
    font-family: var(--sans);
    font-size: 15px;
    font-weight: 700;
    letter-spacing: 2px;
    text-transform: uppercase;
    padding: 12px 36px;
    border: none;
    border-radius: 6px;
    cursor: pointer;
    transition: all 0.15s;
  }

  .btn-on {
    background: var(--accent2);
    color: #001a0d;
  }
  .btn-on:hover  { filter: brightness(1.15); transform: translateY(-1px); }
  .btn-on:active { transform: translateY(0); }

  .btn-off {
    background: var(--danger);
    color: #fff;
  }
  .btn-off:hover  { filter: brightness(1.15); transform: translateY(-1px); }
  .btn-off:active { transform: translateY(0); }

  .btn-cmd {
    background: var(--bg3);
    color: var(--accent);
    border: 1px solid var(--border);
    font-size: 13px;
    padding: 8px 18px;
  }
  .btn-cmd:hover { border-color: var(--accent); }

  .cmd-row {
    display: flex;
    gap: 10px;
    flex-wrap: wrap;
    align-items: center;
  }

  .cmd-result {
    font-family: var(--mono);
    font-size: 12px;
    color: var(--accent2);
    padding: 6px 12px;
    background: rgba(0,255,157,0.06);
    border: 1px solid rgba(0,255,157,0.2);
    border-radius: 4px;
    display: none;
  }

  /* ── Charts grid ── */
  .charts-grid {
    display: grid;
    grid-template-columns: repeat(3, 1fr);
    gap: 16px;
    margin-bottom: 20px;
  }

  .chart-card {
    background: var(--bg2);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 16px;
  }

  .chart-title {
    font-size: 12px;
    color: var(--text2);
    text-transform: uppercase;
    letter-spacing: 1.5px;
    margin-bottom: 12px;
  }

  canvas { width: 100% !important; }

  /* ── ACK log ── */
  .ack-section {
    background: var(--bg2);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 16px;
  }

  .ack-title {
    font-size: 12px;
    color: var(--text2);
    text-transform: uppercase;
    letter-spacing: 1.5px;
    margin-bottom: 12px;
  }

  .ack-table {
    width: 100%;
    border-collapse: collapse;
    font-family: var(--mono);
    font-size: 12px;
  }

  .ack-table th {
    text-align: left;
    color: var(--text2);
    font-size: 11px;
    padding: 4px 8px;
    border-bottom: 1px solid var(--border);
  }

  .ack-table td {
    padding: 6px 8px;
    border-bottom: 1px solid rgba(30,58,95,0.5);
    color: var(--text);
  }

  .success { color: var(--accent2); }
  .failure { color: var(--danger); }

  #last-update {
    font-family: var(--mono);
    font-size: 11px;
    color: var(--text2);
  }

  /* ── Advanced Commands Panel ── */
  .adv-panel {
    background: var(--bg2);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 20px 24px;
    margin-bottom: 20px;
  }

  .adv-panel-title {
    font-size: 12px;
    color: var(--text2);
    text-transform: uppercase;
    letter-spacing: 1.5px;
    margin-bottom: 14px;
  }

  .adv-tabs {
    display: flex;
    gap: 6px;
    margin-bottom: 16px;
    flex-wrap: wrap;
  }

  .adv-tab {
    background: var(--bg3);
    border: 1px solid var(--border);
    color: var(--text2);
    font-family: var(--sans);
    font-size: 13px;
    font-weight: 600;
    padding: 6px 16px;
    border-radius: 4px;
    cursor: pointer;
    transition: all 0.15s;
  }

  .adv-tab.active, .adv-tab:hover {
    border-color: var(--accent);
    color: var(--accent);
  }

  .adv-tab-content { display: none; }
  .adv-tab-content.active { display: block; }

  .adv-desc {
    font-size: 12px;
    color: var(--text2);
    margin-bottom: 14px;
    font-family: var(--mono);
  }

  .adv-grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
    gap: 20px;
  }

  .adv-group { display: flex; flex-direction: column; gap: 8px; }

  .adv-group-title {
    font-size: 11px;
    color: var(--accent);
    text-transform: uppercase;
    letter-spacing: 1px;
    margin-bottom: 4px;
    border-bottom: 1px solid var(--border);
    padding-bottom: 4px;
  }

  .adv-row {
    display: flex;
    align-items: center;
    gap: 10px;
    flex-wrap: wrap;
  }

  .adv-label {
    font-size: 12px;
    color: var(--text2);
    min-width: 130px;
    font-family: var(--mono);
  }

  .adv-input, .adv-select {
    background: var(--bg3);
    border: 1px solid var(--border);
    color: var(--text);
    font-family: var(--mono);
    font-size: 13px;
    padding: 5px 10px;
    border-radius: 4px;
    width: 160px;
    transition: border-color 0.15s;
  }

  .adv-input:focus, .adv-select:focus {
    outline: none;
    border-color: var(--accent);
  }

  .error-banner {
    background: rgba(255,59,92,0.1);
    border: 1px solid var(--danger);
    border-radius: 6px;
    padding: 10px 16px;
    font-family: var(--mono);
    font-size: 13px;
    color: var(--danger);
    margin-bottom: 16px;
    display: none;
  }
</style>
</head>
<body>

<header>
  <div class="logo"><span class="live-dot"></span>Qmax Monitor</div>
  <div class="header-right">
    <select id="device-select" onchange="setDevice(this.value)"></select>
    <span id="last-update">—</span>
  </div>
</header>

<div class="main">

  <div class="error-banner" id="error-banner"></div>

  <!-- Status strip -->
  <div class="status-strip">
    <div class="stat-card" id="card-voltage">
      <div class="stat-label">Voltage AB</div>
      <div class="stat-value" id="val-vab">—</div>
      <div class="stat-unit">Volts</div>
    </div>
    <div class="stat-card" id="card-current">
      <div class="stat-label">Current AB</div>
      <div class="stat-value" id="val-iab">—</div>
      <div class="stat-unit">Amps</div>
    </div>
    <div class="stat-card" id="card-freq">
      <div class="stat-label">Frequency</div>
      <div class="stat-value" id="val-freq">—</div>
      <div class="stat-unit">Hz</div>
    </div>
    <div class="stat-card" id="card-kwh">
      <div class="stat-label">Energy</div>
      <div class="stat-value" id="val-kwh">—</div>
      <div class="stat-unit">kWh</div>
    </div>
    <div class="stat-card" id="card-temp">
      <div class="stat-label">Temperature</div>
      <div class="stat-value" id="val-temp">—</div>
      <div class="stat-unit">°C</div>
    </div>
    <div class="stat-card" id="card-rssi">
      <div class="stat-label">RSSI</div>
      <div class="stat-value" id="val-rssi">—</div>
      <div class="stat-unit">dBm / signal</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Flow Rate</div>
      <div class="stat-value" id="val-flow">—</div>
      <div class="stat-unit">m³/h</div>
    </div>
    <div class="stat-card">
      <div class="stat-label">Cumulative Flow</div>
      <div class="stat-value" id="val-cumflow">—</div>
      <div class="stat-unit">m³</div>
    </div>
    <!-- Meter Date card removed -->
    <div class="stat-card">
      <div class="stat-label">Time to Surface</div>
      <div class="stat-value" id="val-tts">—</div>
      <div class="stat-unit">Seconds</div>
    </div>
    <div class="stat-card danger" id="card-fault-timer" style="display:none;">
      <div class="stat-label">Fault Timer</div>
      <div class="stat-value" id="val-fault-timer">—</div>
      <div class="stat-unit">Seconds remaining</div>
    </div>
  </div>

  <!-- Motor control section -->
  <div class="motor-section">
    <div>
      <div class="motor-label">Motor Status</div>
      <div class="motor-status-badge motor-off" id="motor-badge">OFF</div>
    </div>
    <div>
      <div class="motor-label">Mode Status</div>
      <div class="motor-status-badge motor-off" id="mode-badge">—</div>
    </div>
    <div>
      <div class="motor-label">Error</div>
      <div style="font-family:var(--mono);font-size:13px;" id="error-display">—</div>
    </div>
    <div style="margin-left:auto;">
      <div class="motor-label" style="margin-bottom:10px;">Motor Control</div>
      <div style="display:flex;gap:12px;">
        <button class="btn btn-on"  id="btn-motor-on"  onclick="motorControl(1)">MOTOR ON</button>
        <button class="btn btn-off" id="btn-motor-off" onclick="motorControl(0)">MOTOR OFF</button>
      </div>
    </div>
    <div>
      <div class="motor-label" style="margin-bottom:10px;">Quick Commands</div>
      <div class="cmd-row">
        <button class="btn btn-cmd" onclick="sendCmd(6,{})">Reset Error</button>
        <button class="btn btn-cmd" onclick="sendCmd(11,{})">Restart</button>
      </div>
      <div class="cmd-result" id="cmd-result"></div>
    </div>
  </div>

  <!-- ── Advanced Commands Panel ── -->
  <div class="adv-panel">
    <div class="adv-panel-title">Advanced Commands</div>
    <div class="adv-tabs">
      <button class="adv-tab active" onclick="showTab('tab-mode')">Mode Control</button>
      <button class="adv-tab" onclick="showTab('tab-calib-val')">Calibrate by Value</button>
      <button class="adv-tab" onclick="showTab('tab-threshold')">Threshold Setting</button>
    </div>

    <!-- PacketID 5 – Mode Control -->
    <div class="adv-tab-content active" id="tab-mode">
      <div class="adv-desc">PacketID 5 — Switches between Manual (0) and Auto (1) mode.</div>
      <div class="adv-row">
        <label class="adv-label">Mode</label>
        <select id="mode-val" class="adv-select">
          <option value="0">0 – Manual</option>
          <option value="1">1 – Auto</option>
        </select>
        <button class="btn btn-cmd" onclick="sendModeControl()">Send Mode Control</button>
      </div>
    </div>

    <!-- PacketID 7 – Calibrate by Value -->
    <div class="adv-tab-content" id="tab-calib-val">
      <div class="adv-desc">PacketID 7 — Auto-calibrates by comparing measured vs expected values.</div>
      <div class="adv-row">
        <label class="adv-label">Calib Type</label>
        <select id="cv-type" class="adv-select">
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
      <div class="adv-row" style="margin-top:12px;">
        <button class="btn btn-cmd" onclick="sendCalibByValue()">Send Calibrate by Value</button>
      </div>
    </div>

    <!-- PacketID 3 – Threshold Setting -->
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

  <!-- Charts -->
  <div class="charts-grid">
    <div class="chart-card">
      <div class="chart-title">Voltage (V)</div>
      <canvas id="chart-voltage" height="160"></canvas>
    </div>
    <div class="chart-card">
      <div class="chart-title">Current (A)</div>
      <canvas id="chart-current" height="160"></canvas>
    </div>
    <div class="chart-card">
      <div class="chart-title">Active Power (kW)</div>
      <canvas id="chart-power" height="160"></canvas>
    </div>
    <div class="chart-card">
      <div class="chart-title">Power Factor</div>
      <canvas id="chart-pf" height="160"></canvas>
    </div>
    <div class="chart-card">
      <div class="chart-title">Temperature (°C)</div>
      <canvas id="chart-temp" height="160"></canvas>
    </div>
    <div class="chart-card">
      <div class="chart-title">Energy kWh</div>
      <canvas id="chart-kwh" height="160"></canvas>
    </div>
  </div>

  <!-- ACK log -->
  <div class="ack-section">
    <div class="ack-title">Command ACK log</div>
    <table class="ack-table">
      <thead>
        <tr>
          <th>Date & Time</th>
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

<script>
// Initial data injected from server
const initialDevices = {{ initial_devices | tojson | safe if initial_devices else "[]" }};
const initialData = {{ initial_data | tojson | safe if initial_data else "null" }};
const initialThresholds = {{ initial_thresholds | tojson | safe if initial_thresholds else "null" }};
let currentDevice = "{{ initial_device_id or '860710081338181' }}";
const chartOptions = {
  responsive: true,
  animation: false,
  plugins: { legend: { labels: { color: "#6b8aaa", font: { size: 11 } } } },
  scales: {
    x: { ticks: { color: "#6b8aaa", maxTicksLimit: 6, font: { size: 10 } }, grid: { color: "#1e3a5f" } },
    y: { ticks: { color: "#6b8aaa", font: { size: 10 } }, grid: { color: "#1e3a5f" } }
  }
};

function makeChart(id, labels, datasets) {
  const ctx = document.getElementById(id).getContext("2d");
  return new Chart(ctx, {
    type: "line",
    data: { labels, datasets },
    options: { ...chartOptions }
  });
}

const colors = {
  ab: "#00d4ff", bc: "#00ff9d", ca: "#ffb800",
  pf: "#a78bfa", temp: "#ff6b6b", kwh: "#4ade80"
};

function ds(label, color, data) {
  return { label, data, borderColor: color, backgroundColor: "transparent",
           borderWidth: 1.5, pointRadius: 0, tension: 0.3 };
}

let charts = {};

function initCharts() {
  charts.voltage = makeChart("chart-voltage", [], [
    ds("AB", colors.ab, []), ds("BC", colors.bc, []), ds("CA", colors.ca, [])
  ]);
  charts.current = makeChart("chart-current", [], [
    ds("AB", colors.ab, []), ds("BC", colors.bc, []), ds("CA", colors.ca, [])
  ]);
  charts.power = makeChart("chart-power", [], [
    ds("AB", colors.ab, []), ds("BC", colors.bc, []), ds("CA", colors.ca, [])
  ]);
  charts.pf   = makeChart("chart-pf",   [], [ds("PF",   colors.pf,   [])]);
  charts.temp = makeChart("chart-temp", [], [ds("Temp", colors.temp, [])]);
  charts.kwh  = makeChart("chart-kwh",  [], [ds("kWh",  colors.kwh,  [])]);
}

function updateCharts(history) {
  if (!history.length) return;
  const labels = history.map(r => {
    const d = new Date(r.received_at);
    return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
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
    [0, history.map(r => (r.current_ab < 1.0 ? 0 : r.current_ab))],
    [1, history.map(r => (r.current_bc < 1.0 ? 0 : r.current_bc))],
    [2, history.map(r => (r.current_ca < 1.0 ? 0 : r.current_ca))]
  );
  set(charts.power,
    [0, history.map(r => (r.current_ab < 1.0 ? 0 : r.active_power_ab / 1000))],
    [1, history.map(r => (r.current_bc < 1.0 ? 0 : r.active_power_bc / 1000))],
    [2, history.map(r => (r.current_ca < 1.0 ? 0 : r.active_power_ca / 1000))]
  );
  // PF is a global reading — zero it out if ALL phases have no current
  set(charts.pf,   [0, history.map(r => {
    const allOff = (r.current_ab < 1.0) && (r.current_bc < 1.0) && (r.current_ca < 1.0);
    return allOff ? 0 : r.power_factor;
  })]);
  set(charts.temp, [0, history.map(r => r.temperature)]);
  set(charts.kwh,  [0, history.map(r => r.energy_kwh)]);
}

// Render initial data if present
function renderInitial() {
  if (initialDevices.length) {
    const sel = document.getElementById("device-select");
    sel.innerHTML = initialDevices.map(id =>
      `<option value="${id}" ${id === currentDevice ? 'selected' : ''}>${id}</option>`
    ).join("");
  }
  if (initialData) {
    displayData(initialData);
  }
  if (initialThresholds) {
    displayThresholds(initialThresholds);
  }
}

function displayData(d) {
    document.getElementById("val-vab").textContent  = (d.voltage_ab  || 0).toFixed(1);
    let cur_ab = d.current_ab || 0;
    if (cur_ab < 1.0) cur_ab = 0;
    document.getElementById("val-iab").textContent  = cur_ab.toFixed(3);
    document.getElementById("val-freq").textContent = (d.frequency   || 0).toFixed(1);
    document.getElementById("val-kwh").textContent  = (d.energy_kwh  || 0).toFixed(3);
    document.getElementById("val-temp").textContent = (d.temperature || 0).toFixed(0);
    document.getElementById("val-rssi").textContent = d.rssi || "—";
    let flow = d.flow_rate;
    document.getElementById("val-flow").textContent      = (flow != null && parseFloat(flow) !== -1) ? parseFloat(flow).toFixed(3) : "—";

    let cumflow = d.pos_cum_flow;
    document.getElementById("val-cumflow").textContent   = (cumflow != null && parseInt(cumflow) !== -1) ? cumflow : "—";
    document.getElementById("val-tts").textContent       = d.time_to_surface != null ? parseFloat(d.time_to_surface).toFixed(0) : "—";

    const faultCard = document.getElementById("card-fault-timer");
    if (d.error_code !== 0 && d.error_code !== 1 && d.fault_timer_sec > 0) {
        faultCard.style.display = "block";
        document.getElementById("val-fault-timer").textContent = d.fault_timer_sec;
    } else {
        faultCard.style.display = "none";
    }

    const motorBadge = document.getElementById("motor-badge");
    if (d.motor_status === 1) {
      motorBadge.textContent = "ON";
      motorBadge.className = "motor-status-badge motor-on";
    } else {
      motorBadge.textContent = "OFF";
      motorBadge.className = "motor-status-badge motor-off";
    }
    updateMotorButtons(d.motor_status);

    const modeBadge = document.getElementById("mode-badge");
    if (d.mode === 1) {
      modeBadge.textContent = "AUTO";
      modeBadge.className = "motor-status-badge motor-on";
    } else if (d.mode === 0) {
      modeBadge.textContent = "MANUAL";
      modeBadge.className = "motor-status-badge motor-off";
    } else {
      modeBadge.textContent = "—";
      modeBadge.className = "motor-status-badge motor-off";
    }

    const errEl = document.getElementById("error-display");
    const banner = document.getElementById("error-banner");
    if (d.error_code === 1 || d.error_code === 0) {
      errEl.style.color = "var(--accent2)";
      errEl.textContent = d.error_msg || "SUCCESS";
      banner.style.display = "none";
    } else {
      errEl.style.color = "var(--danger)";
      errEl.textContent = `[${d.error_code}] ${d.error_msg || "ERROR"}`;
      banner.style.display = "block";
      banner.textContent = `⚠ Active fault: ${d.error_msg} (code ${d.error_code}) — Send "Reset Error" to clear`;
    }

    document.getElementById("last-update").textContent =
      "Updated: " + new Date(d.received_at).toLocaleString();
}

function displayThresholds(t) {
    const set = (id, val) => { if (val != null) { const el = document.getElementById(id); if(el) el.value = val; } };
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
    if (!j.ok) return;
    displayData(j.data);
  } catch(e) {}
}

async function refreshHistory() {
  try {
    const r = await fetch(`/api/history?device_id=${currentDevice}&minutes=30`);
    const j = await r.json();
    if (j.ok) updateCharts(j.data);
  } catch(e) {}
}

async function refreshAcks() {
  try {
    const r = await fetch(`/api/acks?device_id=${currentDevice}`);
    const j = await r.json();
    if (!j.ok) return;
    const tbody = document.getElementById("ack-tbody");
    tbody.innerHTML = j.data.map(row => {
      const source = row.msg_seq_no >= 10000 ? '<span style="color:var(--accent)">WEB</span>' : '<span style="color:var(--text2)">APP</span>';
      return `
      <tr>
        <td>${new Date(row.received_at).toLocaleString()}</td>
        <td>${row.packet_name}</td>
        <td>${source}</td>
        <td>${row.msg_seq_no}</td>
        <td class="${row.error_code === 0 ? 'success' : 'failure'}">${row.error_msg}</td>
      </tr>
    `;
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

function setDevice(id) {
  currentDevice = id;
  // Update URL without refreshing for bookmarkability
  const url = new URL(window.location);
  url.searchParams.set('device_id', id);
  window.history.pushState({}, '', url);
  
  refreshLatest();
  refreshHistory();
  refreshAcks();
  refreshThresholds();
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
    el.textContent = j.ok
      ? `Sent PacketID=${packetId} seqno=${j.seq}`
      : `Error: ${j.error}`;
    setTimeout(() => el.style.display = "none", 4000);
    setTimeout(refreshAcks, 3000);
  } catch(e) {}
}

async function refreshThresholds() {
  try {
    const r = await fetch(`/api/thresholds?device_id=${currentDevice}`);
    const j = await r.json();
    if (!j.ok) return;
    displayThresholds(j.data);
  } catch(e) {}
}

function updateMotorButtons(s) {
  var on  = document.getElementById("btn-motor-on");
  var off = document.getElementById("btn-motor-off");
  if (!on || !off) return;
  if (s == 1) {
    on.style.cssText  = "background:#2a3a4a !important;color:#4a6a8a;cursor:not-allowed;transform:none;filter:none;";
    off.style.cssText = "background:#ff3b5c !important;color:#fff;cursor:pointer;";
  } else {
    on.style.cssText  = "background:#00ff9d !important;color:#001a0d;cursor:pointer;";
    off.style.cssText = "background:#2a3a4a !important;color:#4a6a8a;cursor:not-allowed;transform:none;filter:none;";
  }
}

function motorControl(state) {
  sendCmd(1, { Motor_Control: state });
}

// ── Advanced command senders ────────────────────────────────────────────────

function showTab(id) {
  document.querySelectorAll(".adv-tab-content").forEach(el => el.classList.remove("active"));
  document.querySelectorAll(".adv-tab").forEach(el => el.classList.remove("active"));
  document.getElementById(id).classList.add("active");
  event.target.classList.add("active");
}

function sendModeControl() {
  const mode = parseInt(document.getElementById("mode-val").value);
  sendCmd(5, { Mode: mode });
}

function sendCalibByValue() {
  const extra = {
    Calib_val:      parseInt(document.getElementById("cv-type").value),
    CurrentValue:   parseFloat(document.getElementById("cv-current").value),
    ExpectedValue:  parseFloat(document.getElementById("cv-expected").value),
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

// Init
renderInitial(); // Immediate render of injected data
initCharts();
refreshLatest();
refreshHistory();
refreshAcks();
loadDevices(); // Refresh list in background

// Auto-refresh
setInterval(refreshLatest,     5000);
setInterval(refreshHistory,   30000);
setInterval(refreshAcks,      10000);
setInterval(refreshThresholds, 30000);
</script>
</script>
</body>
</html>"""




@app.route("/")
def dashboard():
    # Fetch initial data to avoid refresh lag
    devices = []
    latest_data = None
    thresholds = None
    device_id = request.args.get("device_id")
    
    try:
        conn = get_db()
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        
        # 1. Get devices
        cur.execute("SELECT device_id FROM devices ORDER BY last_seen_at DESC")
        devices = [r["device_id"] for r in cur.fetchall()]
        
        if not device_id and devices:
            device_id = devices[0]
            
        if device_id:
            # 2. Get latest heartbeat
            cur.execute("""
                SELECT * FROM heartbeat_readings 
                WHERE device_id = %s 
                ORDER BY received_at DESC LIMIT 1
            """, (device_id,))
            row = cur.fetchone()
            if row:
                latest_data = dict(row)
                latest_data["received_at"] = latest_data["received_at"].isoformat()
            
            # 3. Get thresholds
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
