CREATE TABLE IF NOT EXISTS heartbeat_readings (
    id              BIGSERIAL PRIMARY KEY,
    device_id       TEXT        NOT NULL,
    power_status    SMALLINT,
    motor_status    SMALLINT,
    mode            SMALLINT,
    rssi            INTEGER,
    voltage_ab      FLOAT,
    current_ab      FLOAT,
    active_power_ab     FLOAT,
    reactive_power_ab   FLOAT,
    apparent_power_ab   FLOAT,
    voltage_bc      FLOAT,
    current_bc      FLOAT,
    active_power_bc     FLOAT,
    reactive_power_bc   FLOAT,
    apparent_power_bc   FLOAT,
    voltage_ca      FLOAT,
    current_ca      FLOAT,
    active_power_ca     FLOAT,
    reactive_power_ca   FLOAT,
    apparent_power_ca   FLOAT,
    frequency       FLOAT,
    energy_kwh      FLOAT,
    temperature     FLOAT,
    power_factor    FLOAT,
    error_code      INTEGER,
    error_msg       TEXT,
    device_timestamp    TEXT,
    flow_rate           FLOAT,
    pos_cum_flow        FLOAT,
    meter_date          TEXT,
    time_to_surface     INTEGER,
    fault_timer_sec     INTEGER,
    received_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_hb_device_time ON heartbeat_readings (device_id, received_at DESC);

CREATE TABLE IF NOT EXISTS command_acks (
    id              BIGSERIAL PRIMARY KEY,
    device_id       TEXT        NOT NULL,
    packet_id       SMALLINT    NOT NULL,
    packet_name     TEXT        NOT NULL,
    msg_seq_no      INTEGER,
    error_code      INTEGER     NOT NULL,
    error_msg       TEXT        NOT NULL,
    hw_version      TEXT,
    pcb_version     TEXT,
    sw_version      TEXT,
    slave_temperature   FLOAT,
    thr_sht_crt_crnt    FLOAT,
    thr_lck_rtr_crnt    FLOAT,
    thr_ovr_voltage     INTEGER,
    thr_sag_voltage     INTEGER,
    thr_ovr_freq        FLOAT,
    thr_und_freq        FLOAT,
    thr_ovr_crnt        FLOAT,
    thr_dry_run_crnt    FLOAT,
    thr_imb_pct         INTEGER,
    raw_payload     JSONB,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ack_device_time ON command_acks (device_id, received_at DESC);

CREATE TABLE IF NOT EXISTS device_events (
    id              BIGSERIAL PRIMARY KEY,
    device_id       TEXT        NOT NULL,
    event_type      TEXT        NOT NULL,
    topic           TEXT,
    payload         TEXT,
    received_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS devices (
    device_id       TEXT        PRIMARY KEY,
    first_seen_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error_code INTEGER,
    last_rssi       INTEGER
);

CREATE TABLE IF NOT EXISTS device_thresholds (
    device_id           TEXT        PRIMARY KEY,
    thr_sht_crt_crnt    FLOAT,
    thr_lck_rtr_crnt    FLOAT,
    thr_ovr_voltage     FLOAT,
    thr_sag_voltage     FLOAT,
    thr_ovr_freq        FLOAT,
    thr_und_freq        FLOAT,
    thr_ovr_crnt        FLOAT,
    thr_dry_run_crnt    FLOAT,
    thr_imb_pct         FLOAT,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
