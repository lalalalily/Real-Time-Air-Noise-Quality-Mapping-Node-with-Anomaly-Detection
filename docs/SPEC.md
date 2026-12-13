# System Specification — Air & Noise Quality Mapping Node (v3.2 Software Stack)

## 1. Telemetry JSON Contract (`schema_version = 1`)

- **Live telemetry topic:** `city/{node_id}/data` (single JSON object, QoS 1)
- **Offline batch topic:** `city/{node_id}/batch` (JSON array of 1–15 objects per chunk, QoS 1, processed as storage-only backfill)
- **Connection LWT topic:** `city/{node_id}/status` (`{"node_id": "hero-01", "status": "offline", "ts": "..."}`)
- **Simulator ground truth topic:** `city/gt`
- **ESP32 MQTT client library:** `256dpi/arduino-mqtt` (supports QoS 1 publishing, unlike `PubSubClient`).

```json
{
    "schema_version": 1,
    "seq": 1042,
    "node_id": "hero-01",
    "ts": "2026-12-13T09:15:00Z",
    "time_src": "gps",
    "mode": "mobile",
    "lat": 40.5897,
    "lon": 49.6686,
    "fix": true,
    "sats": 8,
    "gas_raw": 1420,
    "gas_ratio": 0.85,
    "temp": 18.4,
    "rh": 61.2,
    "noise_idx": 38.4,
    "noise_peak": 64.0,
    "noise_hits": 0,
    "edge_alert": false,
    "sim": false
}
```

- `ts`: UTC ISO-8601 with a `Z` suffix or `+00:00` offset; naive timestamps are rejected.
- **Nullable fields:** `lat` and `lon` (when `fix == false`), plus all sensor channels (`gas_raw`, `gas_ratio`, `temp`, `rh`, `noise_idx`, `noise_peak`, `noise_hits`) when a sensor fails (`NaN` serialized as `null`).
- `gas_ratio` is consumed as a telemetry value; this software stack does not calculate a physical `$R_0$` or derive `gas_ratio` from `gas_raw`. The simulator synthesizes the ratio, scales it as `gas_voltage = min(2.50, max(0.0, gas_ratio * 2.00))`, and converts it to raw ADC counts as `gas_raw = round((gas_voltage / 2.50) * 4095)`. Thus `gas_ratio = 1.0` corresponds to `2.00 V` and `3276` ADC counts.
- **Excluded fields:** Barometric pressure (`pres`) and particulate matter (`pm*`) do not exist in this build.

---

## 2. Docker Services & MQTT Broker Modes

Four services run on a private Docker bridge network in `docker-compose.yml`:

1. **`mosquitto` (`eclipse-mosquitto:2.0`):** Port `1883:1883`, gated under `profiles: ["local-broker"]`, with `restart: unless-stopped`. Container entrypoint generates `/mosquitto/config/pwfile` via `mosquitto_passwd -b -c /mosquitto/config/pwfile "$MQTT_USER" "$MQTT_PASS"` before starting `mosquitto -c /mosquitto/config/mosquitto.conf` (`allow_anonymous false`, `password_file /mosquitto/config/pwfile`). Persistence uses the named `mosquitto_data:/mosquitto/data` volume and queues up to `10,000` messages. The broker healthcheck authenticates using `MQTT_USER` and `MQTT_PASS`; `mosquitto/pwfile` is gitignored.
2. **`db` (`mysql:8.4`):** Launched with `command: ["--default-time-zone=+00:00"]`, `expose: ["3306"]` (never publish port `3306` to the host), mounting `mysqldata:/var/lib/mysql` and `./db/init.sql`, with a `mysqladmin ping` healthcheck and `restart: unless-stopped`.
3. **`app` (Python 3.11+ FastAPI):** Port `8000:8000`, `TZ=UTC`, loading `.env`, mounting `./data:/app/data`, depending on healthy `db`, with `restart: unless-stopped`.
4. **`simulator` (same image as `app`):** Runs `python sim.py --speed ${SIM_SPEED:-1}`, mounting `./data:/app/data`, gated under `profiles: ["sim"]`; it has no restart policy.

- **Local Bench / Simulator Mode:** Start with `docker compose --profile local-broker --profile sim up -d` and set `MQTT_HOST=mosquitto`, `MQTT_PORT=1883`, `MQTT_TLS=false` in `.env`.
- **Outdoor Walking Mode:** Point `.env` (`MQTT_HOST`, `MQTT_PORT=8883`, `MQTT_TLS=true`, `MQTT_USER`, `MQTT_PASS`) to an internet-reachable cloud MQTT broker (such as HiveMQ Cloud Serverless or a VPS) so the ESP32 on a phone hotspot and the backend share connectivity. Expose the dashboard via VPS or HTTPS tunnel and add that origin to Google Maps HTTP referrers.
- **Persistent MQTT Session:** Backend `aiomqtt` client connects with `identifier="air-noise-backend"` and `clean_session=False` so QoS 1 messages queue during backend restarts.

---

## 3. MySQL 8.4 Database Schema (`db/init.sql`)

All timestamps are stored in UTC (`DATETIME(3)`). Deduplication uses `INSERT INTO readings (...) VALUES (...) ON DUPLICATE KEY UPDATE id = id` so duplicate `(node_id, ts)` packets are ignored without hiding truncation or type errors.

```sql
CREATE TABLE IF NOT EXISTS readings (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    schema_version TINYINT NOT NULL,
    seq INT UNSIGNED NOT NULL,
    node_id VARCHAR(32) NOT NULL,
    ts DATETIME(3) NOT NULL,
    time_src VARCHAR(8) NOT NULL,
    mode VARCHAR(8) NOT NULL,
    lat DOUBLE NULL,
    lon DOUBLE NULL,
    fix BOOLEAN NOT NULL,
    sats TINYINT UNSIGNED NOT NULL,
    gas_raw SMALLINT UNSIGNED NULL,
    gas_ratio FLOAT NULL,
    temp FLOAT NULL,
    rh FLOAT NULL,
    noise_idx FLOAT NULL,
    noise_peak FLOAT NULL,
    noise_hits SMALLINT UNSIGNED NULL,
    edge_alert BOOLEAN NOT NULL,
    sim BOOLEAN NOT NULL,
    is_fault BOOLEAN NOT NULL DEFAULT FALSE,
    triggered_layers VARCHAR(64) NOT NULL DEFAULT '',
    event_label VARCHAR(64) NOT NULL DEFAULT 'Normal',
    UNIQUE KEY uq_node_ts (node_id, ts),
    KEY idx_ts (ts)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS events (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    node_id VARCHAR(32) NOT NULL,
    start_ts DATETIME(3) NOT NULL,
    end_ts DATETIME(3) NOT NULL,
    lat DOUBLE NULL,
    lon DOUBLE NULL,
    triggered_layers VARCHAR(64) NOT NULL,
    event_label VARCHAR(64) NOT NULL,
    severity VARCHAR(16) NOT NULL,
    sim BOOLEAN NOT NULL,
    KEY idx_events_start (start_ts)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

---

## 4. Pure In-Memory Six-Layer Detector (`backend/detector.py`)

`backend/detector.py` must have **zero** database, MQTT, or FastAPI imports so live ingestion and offline `eval.py` share identical detection logic.

- **Entry signature:** `process_packet(packet: dict, now: datetime | None = None, backfill: bool = False, replay_mode: bool = False) -> dict`
- **Pre-Detector Deduplication & Backfill Guard:**
    - Maintain `last_live_ts[node_id]` in memory. On live packets (`backfill=False`), if `ts <= last_live_ts[node_id]`, return `{"duplicate": True}` immediately without mutating streaks, rolling windows, or DB.
    - When `backfill=True` (batch chunks): run L0 value/null checks for row labeling, persist to `readings` only, and **never** mutate live rolling windows, emit `events`, or trigger Telegram alerts.
- **L0 — Data Quality & Fault Isolation:**
    - Flatline: `std == 0` over 10 consecutive samples on unrounded `gas_raw` or `noise_idx`.
    - Rail/Null: `gas_raw in (0, 4095)` or `None`/`NaN` on sensor channels.
    - Stale timestamp: `(now - ts).total_seconds() > 30` (skipped when `backfill=True` or `replay_mode=True`).
    - Mobile GPS fault: `mode == "mobile" and (not fix or lat is None or lon is None)` (marks location invalid; environmental channels still evaluate).
    - Faulty channels are masked out before L1–L4 and immediately emit `Hardware / sensor fault`.
- **L1 — Static Sustained Rules (3 consecutive packets / 15 s):**
    - `gas_ratio < 0.55` OR `noise_idx > 75.0` OR `temp > 35.0`.
- **L2 — Short-Window Edge Spike (60-sample / 5-min rolling window):**
    - If `sim == False`: trust `packet["edge_alert"]`.
    - If `sim == True`: compute directional modified z-score (`n >= 20`, `MAD > 0`):
        - `gas_ratio`: `0.6745 * (median - x) / MAD > 3.5` (drops only).
        - `noise_idx` / `noise_peak` / `temp`: `0.6745 * (x - median) / MAD > 3.5` (rises only).
- **L3 — Context-Aware Per-Node Hourly Baseline (`ZoneInfo("Asia/Baku")`):**
    - Keyed strictly **per `(node_id, baku_hour, is_weekend)`** (never shared across zones). Active once `n >= 30` and `MAD > 0`.
    - Directional score `> 3.5`: `(median - x) / (1.4826 * MAD)` for `gas_ratio`; `(x - median) / (1.4826 * MAD)` for `noise_idx` and `temp`.
    - Update L3 rolling buffers **only** from unflagged samples (`not is_fault and not is_anomaly`).
- **L4 — Multivariate Isolation Forest (Calibrated Tail Threshold + Persistence):**
    - Feature vector: `[gas_ratio, noise_idx, noise_peak, temp, rh, sin(2*pi*h/24), cos(2*pi*h/24), is_weekend]`.
    - Fit `IsolationForest(n_estimators=100, contamination="auto", random_state=42)` on up to `50,000` clean subsampled training rows. Calibrate `score_threshold = np.percentile(train_decision_scores, 0.1)` (0.1st percentile) and cache fitted L3 + L4 state in `/app/data/detector_baseline.joblib` via `joblib`.
    - L4 triggers only if `score < score_threshold` for **3 consecutive packets (15 s)** OR immediately if corroborated by L2 or L3.
- **L5 — Spatial Neighbor Check (`sim == True` only, in-memory Haversine):**
    - Neighbor radius: **`650 m`** (captures orthogonal `423–445 m` and diagonal `614 m` grid neighbors).
    - Compare **baseline-normalized residuals** ($r_i = x_i - \text{node\_median}_i$) against the IDW-weighted residual of neighbors within `650 m` ($w_i = 1 / d_i^2$, with noise interpolated in the energy domain: $10 \log_{10}(\sum w_i 10^{L_i/10} / \sum w_i)$). An unsupported single-node residual spike is a hardware fault only when the anomaly is isolated to one sensor channel and L4 is not triggered; anomalies across multiple channels or corroborated by L4 are classified by the normal cross-sensor rules instead. A multi-neighbor residual shift can indicate a real plume.
    - With one valid neighbor, an aligned IDW residual shift can indicate a shared shift; otherwise, the target residual is fault-like only when it is the node's sole anomalous sensor channel and L4 is not triggered. With two or more valid neighbors, at least two must support the IDW residual shift for plume classification.

---

## 5. Deterministic Cross-Sensor Classifier Precedence

Evaluate in strict order from top to bottom:

1. **`Hardware / sensor fault`:** L0 fault triggered, or an L5 single-node residual spike on a simulated node is anomalous on at most one sensor channel and `l4_triggered` is false. If multiple channels are anomalous or L4 corroborates the reading, do not add an L5 spatial hardware fault; evaluate the remaining classifier rules normally.
2. **`Humidity / thermal drift` (suppressed):** L1–L4 triggered on `gas_ratio` alone while `rh > 85.0` or 5-min `temp` rise `> 3.0 °C`, and `abs(delta_gas_5m) < 0.15`. An active multivariate L4 trigger blocks this gas-only suppression.
3. **`Combustion / chemical fumes`:** `gas_ratio` anomalous (`< 0.55` or L2/L3 drop) AND `noise_idx < 70.0`.
4. **`Heavy traffic`:** `noise_idx > 68.0` AND `gas_ratio < 0.78` AND `7 <= baku_hour <= 21`.
5. **`Horn / siren / impulsive noise`:** `noise_peak > 80.0` AND `(noise_peak - noise_idx) >= 20.0` AND `gas_ratio >= 0.65`.
6. **`General multivariate anomaly`:** L4 triggered (3-packet sustained or L2/L3 corroborated) without matching rules 1–5.

Before applying this precedence, at least one detector layer (`L0`–`L5`) must have fired. If none fired, the reading is `Normal` and no event or Telegram alert is emitted.

---

## 6. Frontend, Telegram Alerts, Simulator & Evaluation Protocol

### Frontend & HTTP Endpoints (`backend/main.py`, `frontend/`)

- Mount `app.mount("/", StaticFiles(directory="frontend", html=True), name="frontend")` **last** so API routes (`/api/health`, `/api/config`, `/api/history`, `/ws`) are never shadowed.
- `GET /api/config`: Returns `{"google_maps_api_key": ..., "map_id": ...}` from `.env` (never hardcode keys in HTML/JS).
- `GET /api/history`: Returns UTC time-bucketed telemetry for the 24-hour replay slider.
- **Google Maps JS API:** Load via `google.maps.importLibrary("maps")` and `google.maps.importLibrary("marker")`. Render nodes with `AdvancedMarkerElement`, mobile GPS trails as consecutive two-point `google.maps.Polyline` segments, and the `75 m x 75 m` IDW heatmap (masked beyond `650 m`) as GeoJSON `Polygon` features via `map.data` (do NOT use `HeatmapLayer`).

### Telegram Notifications (`backend/alerts.py`)

- Send async Telegram Bot API (`sendMessage`) alerts via `httpx` using `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`.
- Suppress alerts when `ALERT_SIM=false` (default) for `sim == True` nodes, during `backfill=True`, or on duplicate packets.
- Enforce an in-memory 5-minute cooldown per `(node_id, event_label)` pair.
- Persisted event severity is `high` for faults and `medium` for non-fault, non-`Normal` events; normal readings do not create alert events. The message renderer maps `high`/`critical` to red, `medium`/`warning` to orange, `low`/`info` to yellow, and unknown severities to white; current event creation emits only `high` and `medium`.

### City Simulator (`sim.py`)

- **Grid:** 12 nodes (`sim-00`..`sim-11`) in a `4 x 3` grid (`lat = round(40.5897 + 0.004 * (i // 4), 5)`, `lon = round(49.6686 + 0.005 * (i % 4), 5)`).
- **Zones (`i % 4`):** `highway (0.80, 68)`, `industrial (0.75, 62)`, `residential (0.95, 42)`, `park (1.00, 28)`.
- **Virtual clock & curves:** Advance a virtual UTC clock by `5 s` per step regardless of `--speed` wall-clock sleep (`5.0 / speed`). Compute `08:30` and `18:00` rush-hour Gaussian peaks in `ZoneInfo("Asia/Baku")`. Scale `gas_voltage = min(2.50, max(0.0, gas_ratio * 2.00))` before mapping `0–2.50 V` to `0–4095` ADC counts; `gas_ratio = 1.0` gives `2.00 V` and `3276` counts. Enforce `noise_peak >= noise_idx` on bursts.
- **Gas-ratio synthesis:** Start from the zone `base_gas_ratio`, subtract `0.08 * rush_intensity`, add Gaussian noise with standard deviation `0.012`, and clamp to `[0, 1]`; event profiles then override combustion (`Uniform(0.38, 0.52)`) and heavy-traffic (`Uniform(0.65, 0.77)`) ratios or floor horn-event ratios at `0.70`. No physical `$R_0$` sensor calculation is implemented by the simulator.
- **Datasets:**
    - Training (7 full days, Mon–Sun): `python sim.py dataset --days 7 --start 2026-11-23T00:00:00Z --seed 100 --events 0 --out data/train_data.jsonl`
    - Evaluation (1 day, 50 seeded events): `python sim.py dataset --days 1 --start 2026-12-01T00:00:00Z --seed 42 --events 50 --out data/test_data.jsonl --labels data/test_labels.json`
- **`test_labels.json` entry schema:** `{"event_id": 1, "label": "Combustion / chemical fumes", "nodes": ["sim-00", "sim-01", "sim-04"], "start_ts": "...", "end_ts": "..."}`.

### Offline Evaluation Protocol (`eval.py`)

- Expand `nodes` lists into per-node ground-truth targets `(node_id, label, start_ts, end_ts)`.
- Merge consecutive positive predictions on the same `node_id` (and same `event_label` for Config D) with gap `<= 15 s` into predicted episodes `[ep_start, ep_end]`.
- **Table 1 (Binary Anomaly Benchmark across Configs A: L1, B: L2, C: L3, D: Full L0–L5 — label-agnostic):** A target matches if any predicted episode on `node_id` overlaps `[start_ts - 15s, end_ts + 15s]`. Report Precision, Recall, F1, False Alarms per node-day, and Mean Detection Delay (s).
- **Table 2 (Config D Multi-Class Event Classification):** Require matching `event_label` inside `[start_ts - 15s, end_ts + 15s]` and output per-class Precision/Recall/F1 plus a confusion matrix.
