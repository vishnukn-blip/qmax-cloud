import os, json, time, logging, re
import paho.mqtt.client as mqtt
import psycopg2
from psycopg2.extras import Json
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("qmax-bridge")

MQTT_HOST  = os.environ["MQTT_HOST"]
MQTT_PORT  = int(os.environ.get("MQTT_PORT", "1883"))
PG_HOST    = os.environ["PG_HOST"]
PG_PORT    = int(os.environ.get("PG_PORT", "5432"))
PG_USER    = os.environ["PG_USER"]
PG_PASSWORD = os.environ["PG_PASSWORD"]
PG_DB      = os.environ["PG_DB"]
INFLUX_URL    = os.environ["INFLUX_URL"]
INFLUX_TOKEN  = os.environ["INFLUX_TOKEN"]
INFLUX_ORG    = os.environ["INFLUX_ORG"]
INFLUX_BUCKET = os.environ["INFLUX_BUCKET"]

# FIX 1: Added THRESHOLD_SET_CMD = 3 (Flutter app sends this PacketID)
THRESHOLD_SET_CMD=3
HEARTBEAT_PACKET=101; MOTOR_CNTRL_ACK=102; CALIBRATION_ACK=103
THRESHOLD_SET_ACK=104; RESET_ENERGY_ACK=105; MODE_CONTROL_ACK=106
RESET_ERROR_ACK=107; CALIBRATION_BY_VALUE_ACK=108; DEV_INFO_RES_PCKT=109
MB_SLV_TEMP_RES_PCKT=110; GET_THRSH_RES_PCKT=111; REST_DEVICE_RES=112

# FIX 2: Added PacketID 3 to PACKET_NAMES so it's no longer dropped as "Unknown"
PACKET_NAMES = {
    3:  "THRESHOLD_SET_CMD",
    101:"HEARTBEAT_PACKET", 102:"MOTOR_CNTRL_ACK", 103:"CALIBRATION_ACK",
    104:"THRESHOLD_SET_ACK", 105:"RESET_ENERGY_ACK", 106:"MODE_CONTROL_ACK",
    107:"RESET_ERROR_ACK", 108:"CALIBRATION_BY_VALUE_ACK", 109:"DEV_INFO_RES_PCKT",
    110:"MB_SLV_TEMP_RES_PCKT", 111:"GET_THRSH_RES_PCKT", 112:"REST_DEVICE_RES",
}

def connect_postgres():
    for attempt in range(15):
        try:
            conn = psycopg2.connect(host=PG_HOST, port=PG_PORT,
                user=PG_USER, password=PG_PASSWORD, dbname=PG_DB, connect_timeout=5)
            conn.autocommit = True
            log.info("Connected to PostgreSQL")
            return conn
        except Exception as e:
            log.warning(f"Postgres not ready ({e}), retry {attempt+1}/15 in 3s...")
            time.sleep(3)
    raise RuntimeError("Could not connect to PostgreSQL")

pg_conn   = connect_postgres()
pg_cursor = pg_conn.cursor()
influx_client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
write_api = influx_client.write_api(write_options=SYNCHRONOUS)

def safe_pg(sql, params):
    global pg_conn, pg_cursor
    try:
        pg_cursor.execute(sql, params)
    except Exception as e:
        log.error(f"PG error: {e}")
        pg_conn   = connect_postgres()
        pg_cursor = pg_conn.cursor()
        try:
            pg_cursor.execute(sql, params)
        except Exception as e2:
            log.error(f"PG retry failed: {e2}")

def upsert_device(device_id, error_code=None, rssi=None):
    safe_pg("""INSERT INTO devices (device_id,first_seen_at,last_seen_at,last_error_code,last_rssi)
        VALUES (%s,NOW(),NOW(),%s,%s)
        ON CONFLICT (device_id) DO UPDATE
        SET last_seen_at=NOW(),
            last_error_code=COALESCE(%s,devices.last_error_code),
            last_rssi=COALESCE(%s,devices.last_rssi)""",
        (device_id, error_code, rssi, error_code, rssi))

# FIX 3: New function — upserts threshold values into dedicated device_thresholds table
def upsert_thresholds(device_id, thr):
    safe_pg("""
        INSERT INTO device_thresholds (
            device_id,
            thr_sht_crt_crnt, thr_lck_rtr_crnt, thr_ovr_voltage, thr_sag_voltage,
            thr_ovr_freq, thr_und_freq, thr_ovr_crnt, thr_dry_run_crnt, thr_imb_pct,
            updated_at
        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())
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
        thr.get("s"), thr.get("l"), thr.get("ov"), thr.get("sv"),
        thr.get("of"), thr.get("uf"), thr.get("oc"), thr.get("dr"), thr.get("ip"),
        # repeated for ON CONFLICT SET
        thr.get("s"), thr.get("l"), thr.get("ov"), thr.get("sv"),
        thr.get("of"), thr.get("uf"), thr.get("oc"), thr.get("dr"), thr.get("ip"),
    ))
    log.info(f"[{device_id}] Thresholds upserted to device_thresholds table")

# FIX 4: New function — handles PacketID=3 sent by Flutter app
import struct

def handle_threshold_set_cmd(device_id, payload):
    log.info(f"[{device_id}] Received THRESHOLD_SET_CMD")

    try:
        # First byte = PacketID
        packet_id = payload[0]

        if packet_id != THRESHOLD_SET_CMD:
            log.warning(f"[{device_id}] Invalid PacketID in payload")
            return

        # Next 36 bytes = 9 floats
        values = struct.unpack('<9f', payload[1:37])

        thr = {
            "s": values[0],
            "l": values[1],
            "ov": values[2],
            "sv": values[3],
            "of": values[4],
            "uf": values[5],
            "oc": values[6],
            "dr": values[7],
            "ip": values[8],
        }

        # Save to DB
        upsert_thresholds(device_id, thr)

        # ✅ Forward EXACT SAME payload (NO modification)
        topic_out = f"{device_id}/inbox"
        mqttc.publish(topic_out, payload, qos=1)

        log.info(f"[{device_id}] Threshold forwarded correctly (binary)")

    except Exception as e:
        log.error(f"[{device_id}] Error: {e}")



def handle_heartbeat(device_id, d):
    pa=d.get("PhaseA",{}); pb=d.get("PhaseB",{}); pc=d.get("PhaseC",{})

    # Clean current values: if < 1.0A (noise/leakage), set to 0 as requested
    def clean_curr(v):
        if v is None: return None
        try:
            f = float(v)
            return 0.0 if f < 1.0 else f
        except: return v

    cur_a = clean_curr(pa.get("Current"))
    cur_b = clean_curr(pb.get("Current"))
    cur_c = clean_curr(pc.get("Current"))

    def clean_flow(v):
        if v is None: return None
        try:
            f = float(v)
            return None if f == -1.0 else f
        except: return v

    flow_rate = clean_flow(d.get("FlowRate"))
    cum_flow  = clean_flow(d.get("PosCumFlow"))

    safe_pg("""INSERT INTO heartbeat_readings (
            device_id,power_status,motor_status,mode,rssi,
            voltage_ab,current_ab,active_power_ab,reactive_power_ab,apparent_power_ab,
            voltage_bc,current_bc,active_power_bc,reactive_power_bc,apparent_power_bc,
            voltage_ca,current_ca,active_power_ca,reactive_power_ca,apparent_power_ca,
            frequency,energy_kwh,temperature,power_factor,
            error_code,error_msg,device_timestamp,
            flow_rate,pos_cum_flow,meter_date,time_to_surface,fault_timer_sec)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (device_id,
         d.get("PowerStatus"),d.get("MotorStatus"),d.get("Mode"),d.get("rssi"),
         pa.get("VoltageAB"),cur_a,pa.get("ActivePower"),pa.get("ReactivePower"),pa.get("ApparentPower"),
         pb.get("VoltageBC"),cur_b,pb.get("ActivePower"),pb.get("ReactivePower"),pb.get("ApparentPower"),
         pc.get("VoltageCA"),cur_c,pc.get("ActivePower"),pc.get("ReactivePower"),pc.get("ApparentPower"),
         d.get("Frequency"),d.get("kWh"),d.get("Temperature"),d.get("PowerFactor"),
         d.get("errorCode"),d.get("errorMsg"),d.get("TimeStamp"),
         flow_rate,cum_flow,d.get("MeterDate"),int(d.get("FlowElapsedMs", 0) or 0) // 1000,
         d.get("FaultTimerSeconds", d.get("fault_timer_seconds", d.get("FaultTimerSec")))))
    upsert_device(device_id, error_code=d.get("errorCode"), rssi=d.get("rssi"))
    log.info(f"[{device_id}] Heartbeat saved to PostgreSQL")
    try:
        point = Point("energy_heartbeat").tag("device_id", device_id)
        for k,v in [
            ("voltage_ab",pa.get("VoltageAB")),("current_ab",cur_a),
            ("active_power_ab",pa.get("ActivePower")),
            ("voltage_bc",pb.get("VoltageBC")),("current_bc",cur_b),
            ("active_power_bc",pb.get("ActivePower")),
            ("voltage_ca",pc.get("VoltageCA")),("current_ca",cur_c),
            ("active_power_ca",pc.get("ActivePower")),
            ("frequency",d.get("Frequency")),("energy_kwh",d.get("kWh")),
            ("temperature",d.get("Temperature")),("power_factor",d.get("PowerFactor")),
            ("rssi",d.get("rssi")),("error_code_num",d.get("errorCode")),
            ("flow_rate", flow_rate),
            ("pos_cum_flow", cum_flow),
            ("time_to_surface", int(d.get("FlowElapsedMs", 0) or 0) // 1000),
            ("fault_timer_sec", d.get("FaultTimerSeconds", d.get("fault_timer_seconds", d.get("FaultTimerSec")))),
        ]:
            if v is not None:
                point = point.field(k, float(v))
        write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)
        log.info(f"[{device_id}] Written to InfluxDB")
    except Exception as e:
        log.error(f"[{device_id}] InfluxDB error: {e}")

def handle_ack(device_id, packet_id, d):
    # 1. Process threshold data if present (updates the database table)
    thr = {}
    if packet_id in (GET_THRSH_RES_PCKT, THRESHOLD_SET_ACK):
        thr = {"s":d.get("ShrtCrtCurrent"),"l":d.get("LockedRtrCrnt"),
               "ov":d.get("OverVoltage"),"sv":d.get("SagVoltage"),
               "of":d.get("OvrFreq"),"uf":d.get("UndFreq"),
               "oc":d.get("OverCurrent"),"dr":d.get("Under/DryCurrent"),
               "ip":d.get("ImbalanceDtct")}
        upsert_thresholds(device_id, thr)

    # 2. Filter out noisy/redundant packets from the 'command_acks' log (which shows in the UI)
    if packet_id in (MB_SLV_TEMP_RES_PCKT, GET_THRSH_RES_PCKT) \
       or (d.get("MsgSeqNo") == 1 and d.get("errorCode") != 0 and "MISSING" in d.get("errorMsg", "")):
        log.info(f"[{device_id}] Filtering packet {packet_id} from UI log")
        return

    name = PACKET_NAMES.get(packet_id, f"UNKNOWN_{packet_id}")
    safe_pg("""INSERT INTO command_acks (
            device_id,packet_id,packet_name,msg_seq_no,error_code,error_msg,
            hw_version,pcb_version,sw_version,slave_temperature,
            thr_sht_crt_crnt,thr_lck_rtr_crnt,thr_ovr_voltage,thr_sag_voltage,
            thr_ovr_freq,thr_und_freq,thr_ovr_crnt,thr_dry_run_crnt,thr_imb_pct,
            raw_payload)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (device_id,packet_id,name,d.get("MsgSeqNo"),
         d.get("errorCode"),d.get("errorMsg",""),
         d.get("HW Ver"),d.get(" PCB Ver"),d.get("SW Ver"),
         d.get("Temperature") if packet_id==MB_SLV_TEMP_RES_PCKT else None,
         thr.get("s"),thr.get("l"),thr.get("ov"),thr.get("sv"),
         thr.get("of"),thr.get("uf"),thr.get("oc"),thr.get("dr"),thr.get("ip"),
         Json(d)))
    upsert_device(device_id, error_code=d.get("errorCode"))
    log.info(f"[{device_id}] ACK saved: {name}")

def on_message(client, userdata, msg):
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

    if topic.endswith("/will"):
        parts = topic.split("/")
        device_id = parts[0] if parts else "unknown"
        safe_pg("INSERT INTO device_events (device_id,event_type,topic,payload) VALUES (%s,'will',%s,%s)",
                (device_id, topic, payload_str))
        upsert_device(device_id)
        log.warning(f"[{device_id}] Will message — device disconnected")
        return
    try:
        topic_device_id = msg.topic.split("/")[0]
        start = payload_str.find("{")
        end = payload_str.rfind("}") + 1
        clean = payload_str[start:end] if start != -1 and end > start else payload_str
        clean = "".join(c for c in clean if ord(c) >= 32 or c in "\n\r\t")
        clean = clean.replace("\r", "").replace("\n", " ")
        clean = re.sub(
            r'"DeviceID"\s*:.*?"PowerStatus"',
            '"DeviceID": "' + topic_device_id + '", "PowerStatus"',
            clean,
            flags=re.DOTALL
        )
        d = json.loads(clean)
    except Exception as e:
        log.error(f"JSON parse failed: {e}")
        return
    parts = topic.split("/")
    device_id = parts[0] if parts else "unknown"
    if not device_id.isdigit() or len(device_id) != 15:
        log.warning(f"Invalid device_id '{device_id}' from topic '{topic}', skipping.")
        return
    packet_id = d.get("PacketID")
    # Handle Heartbeat (101) - allow missing PacketID if it looks like a heartbeat
    if packet_id == HEARTBEAT_PACKET or ("PowerStatus" in d and "MotorStatus" in d):
        handle_heartbeat(device_id, d)
    # FIX 6: Handle PacketID=3 from Flutter before the generic ACK handler
    elif packet_id == THRESHOLD_SET_CMD:
        handle_threshold_set_cmd(device_id, msg.payload)
    elif packet_id in PACKET_NAMES:
        handle_ack(device_id, packet_id, d)
    else:
        log.warning(f"[{device_id}] Unknown PacketID={packet_id}")

def on_connect(client, userdata, flags, rc):
    if rc == 0:
        client.subscribe("+/message", qos=1)
        client.subscribe("+/will", qos=1)
        client.subscribe("+/command", qos=1) # Listen to commands to catch the malformed app message
        log.info("MQTT connected — subscribed to messages, wills, and commands")
    else:
        log.error(f"MQTT connect failed rc={rc}")

mqttc = mqtt.Client(client_id="qmax-cloud-bridge")
mqttc.username_pw_set(os.environ.get("MQTT_USER", "qmax_user"), os.environ.get("MQTT_PASSWORD", "QmaxUser@1234"))
mqttc.on_connect = on_connect
mqttc.on_message = on_message

log.info(f"Connecting to MQTT {MQTT_HOST}:{MQTT_PORT}...")
while True:
    try:
        mqttc.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
        break
    except Exception as e:
        log.warning(f"MQTT not ready ({e}), retrying in 3s...")
        time.sleep(3)

mqttc.loop_forever()
