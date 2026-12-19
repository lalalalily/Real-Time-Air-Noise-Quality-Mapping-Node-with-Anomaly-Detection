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
    - `gas_ratio < 0.55` OR `noise_idx > 85.0` OR `temp > 35.0`.
    - The initial latch requires three consecutive violating packets whose first-to-third span is no more than `15 s`. Once latched, it stays triggered as long as each next violating packet is no more than `15 s` after the previous packet. A gap over `15 s` or a non-violating packet resets the streak.
- **L2 — Short-Window Edge Spike (60-sample / 5-min rolling window):**
    - If `sim == False`: trust `packet["edge_alert"]`.
    - If `sim == True`: compute directional modified z-score (`n >= 20`, `MAD > 0`). `gas_ratio` uses `0.6745 * (median - x) / MAD` (drops only); `noise_idx`, `noise_peak`, and `temp` use `0.6745 * (x - median) / MAD` (rises only).
    - Fire immediately for `noise_peak` scores `> 3.5` and for any channel score `> 5.5`. For `gas_ratio`, `noise_idx`, and `temp`, scores `> 3.5` and `<= 5.5` require two consecutive qualifying packets for that channel within `15 s`.
- **L3 — Context-Aware Per-Node 15-Minute Baseline (`ZoneInfo("Asia/Baku")`):**
    - Keyed strictly **per `(node_id, baku_hour, baku_minute // 15, is_weekend)`** (never shared across zones or quarter-hours). Active once `n >= 30` and `MAD > 0`.
    - Directional score `(median - x) / (1.4826 * MAD)` for `gas_ratio`; `(x - median) / (1.4826 * MAD)` for `noise_idx` and `temp`. Scores `> 5.5` fire immediately; scores `> 3.5` and `<= 5.5` require two consecutive qualifying packets for that channel within `15 s`.
    - Fit initial L3 buffers from every eligible clean row, in training-file order, retaining the most recent `300` samples per channel and bucket. Online L3 updates add samples only from unflagged packets (`not is_fault and not is_anomaly`).
- **L3/L4 training-row eligibility:** Training data is anomaly-free by construction. Exclude rows only for a bad/non-UTC timestamp, `edge_alert == True`, non-finite required sensor features, or `gas_raw` in `(0, 4095)`. Do not exclude rows based on L1 threshold values; legitimate highway rush-hour training samples are retained.
- **L4 — Multivariate Isolation Forest (Calibrated Tail Threshold + Persistence):**
    - Feature vector: `[gas_ratio, noise_idx, noise_peak, temp, rh, sin(2*pi*h/24), cos(2*pi*h/24), is_weekend]`.
    - `fit_baselines(training_path)` reads eligible rows in file order and returns `(l3_baselines, l4_model, l4_threshold)`. Build L3 buckets from **all** eligible rows; subsample at most `50,000` rows with `random.Random(42)` only for `IsolationForest(n_estimators=100, contamination="auto", random_state=42)` fitting and threshold calibration. Set `l4_threshold = np.percentile(fit_decision_scores, 0.1)`. Cache fitted state in `/app/data/detector_baseline.joblib` via `joblib`; ignore cache entries whose L3 keys are not 4-tuples.
    - L4 triggers only if `score < score_threshold` for **3 consecutive packets (15 s)** OR immediately if corroborated by L2 or L3.
- **L5 — Spatial Neighbor Check (`sim == True` only, in-memory Haversine):**
    - Neighbor radius: **`650 m`** (captures orthogonal `423–445 m` and diagonal `614 m` grid neighbors).
    - Compare **baseline-normalized residuals** ($r_i = x_i - \text{node\_median}_i$) for `gas_ratio`, `noise_idx`, and `temp` against the IDW-weighted residual of neighbors within `650 m` ($w_i = 1 / d_i^2$, with noise interpolated in the energy domain: $10 \log_{10}(\sum w_i 10^{L_i/10} / \sum w_i)$). Minimum anomaly scales are `gas_ratio: 0.10`, `noise_idx: 8.0`, and `temp: 5.0`; each effective scale is the maximum of its listed value and `3.5 * 1.4826 * MAD`. RH is not an L5 channel.
    - An unsupported single-node residual spike is an isolated candidate when the union of anomalous logical channels from L5 residuals, L2 flags, and L3 flags contains at most one channel and L4 is not triggered. It becomes a hardware fault only on the third consecutive candidate packet for that node, with each gap at most `15 s`; a larger gap or a non-candidate resets the streak. On candidate packets one and two, L5 is omitted from triggered layers and its channels do not affect classification. Logical channels are `gas_ratio`, `noise`, and `temp`; both `noise_idx` and `noise_peak` map to `noise`. L0 faults remain immediate, and backfill does not update the isolated-candidate streak. A multi-neighbor residual shift can indicate a real plume.
    - With one valid neighbor, an aligned IDW residual shift can indicate a shared shift; otherwise, the target residual is fault-like only when its sole anomalous logical channel (including corroborating L2/L3 flags) is the only one and L4 is not triggered. With two or more valid neighbors, at least two must support the IDW residual shift for plume classification.
- **Replay output:** When `process_packet(..., replay_mode=True, backfill=False)` returns a processed packet, include `l2_channels` as a channel-to-boolean mapping. This field is omitted for ordinary live processing and backfill.

---

## 5. Deterministic Cross-Sensor Classifier Precedence

Evaluate in strict order from top to bottom:

1. **`Hardware / sensor fault`:** An L0 fault is immediate. An isolated L5 residual candidate on a simulated node has at most one distinct anomalous logical channel in the union of L5 residual, L2, and L3 channel flags, with L4 not triggered; classify it as a hardware fault only on its third consecutive candidate packet for that node, with gaps at most `15 s`. Candidate packets one and two suppress the L5 layer and its channels. Logical channels are `gas_ratio`, `noise`, and `temp`; `noise_idx` and `noise_peak` both map to `noise`. If multiple logical channels are anomalous or L4 corroborates the reading, do not add an isolated-L5 hardware fault; evaluate the remaining classifier rules normally.
2. **`Humidity / thermal drift` (suppressed):** L1–L4 triggered on `gas_ratio` alone while `rh > 85.0` or 5-min `temp` rise `> 3.0 °C`, and `abs(delta_gas_5m) < 0.15`. An active multivariate L4 trigger blocks this gas-only suppression.
3. **`Heavy traffic`:** Define `noise_anomalous = ("noise_idx" in l1_channels) OR l2_channels["noise_idx"] OR l3_channels["noise_idx"] OR (noise_idx > 68.0)`. During `7 <= baku_hour <= 21`, require `noise_anomalous`, a non-null `gas_ratio` satisfying (`gas_ratio < 0.78` OR the L2/L3 gas-ratio flag), `gas_ratio >= 0.55`, and `gas_change is None OR gas_change > -0.16`.
4. **`Combustion / chemical fumes`:** `gas_anomaly` is true AND (`not noise_anomalous` OR `gas_ratio < 0.55` OR `gas_change <= -0.16`).
5. **`Horn / siren / impulsive noise`:** `noise_peak` and `noise_idx` are non-null, `noise_peak - noise_idx >= 20.0`, (`noise_peak > 80.0` OR L2 `noise_peak` flag OR L3 `noise_idx` flag), and non-null `gas_ratio >= 0.65`.
6. **`General multivariate anomaly`:** If L4 triggered, or at least two distinct logical channels among `gas_ratio`, `noise` (`noise_idx` or `noise_peak`), and `temp` are flagged across L1/L2/L3 and persisted L5 channels, return `General multivariate anomaly`. Otherwise return `Normal`.

Before applying this precedence, at least one detector layer (`L0`–`L5`) must have fired. If none fired, the reading is `Normal` and no event or Telegram alert is emitted.

---

## 6. Frontend, Telegram Alerts, Simulator & Evaluation Protocol

### Frontend & HTTP Endpoints (`backend/main.py`, `frontend/`)

- Mount `app.mount("/", StaticFiles(directory="frontend", html=True), name="frontend")` **last** so API routes (`/api/health`, `/api/config`, `/api/history`, `/ws`) are never shadowed.
- `GET /api/config`: Returns `{"google_maps_api_key": ..., "map_id": ...}` from `.env` (never hardcode keys in HTML/JS).
- `GET /api/history`: Returns UTC time-bucketed telemetry for the 24-hour replay slider.
- `GET /api/nodes`: Returns in-memory per-node `last_seen_ts`, `age_s`, and `status`; status is `live` through 10 seconds, `idle` after 10 seconds through 30 seconds, and `offline` after 30 seconds or an offline LWT.
- MQTT telemetry with missing, empty, null, or `(0, 0)` coordinates uses `DEFAULT_FALLBACK_LAT` / `DEFAULT_FALLBACK_LON` (defaults `40.320071`, `49.827177`) after detector processing; live API packets tag the source as `gps` or `configured_fallback`.
- **Google Maps JS API:** Load via `google.maps.importLibrary("maps")` and `google.maps.importLibrary("marker")`. Render nodes with `AdvancedMarkerElement`, mobile GPS trails as consecutive two-point `google.maps.Polyline` segments, and the `75 m x 75 m` IDW heatmap (masked beyond `650 m`) as GeoJSON `Polygon` features via `map.data` (do NOT use `HeatmapLayer`).

### Telegram Notifications (`backend/alerts.py`)

- Send async Telegram Bot API (`sendMessage`) alerts via `httpx` using `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`.
- Suppress alerts when `ALERT_SIM=false` (default) for `sim == True` nodes, during `backfill=True`, or on duplicate packets.
- Enforce an in-memory 5-minute cooldown per `(node_id, event_label)` pair.
- Persisted event severity is `high` for faults and `medium` for non-fault, non-`Normal` events; normal readings do not create alert events. The message renderer maps `high`/`critical` to red, `medium`/`warning` to orange, `low`/`info` to yellow, and unknown severities to white; current event creation emits only `high` and `medium`.

### City Simulator (`sim.py`)

- **Deterministic dataset grid:** Dataset generation keeps 12 nodes (`sim-00`..`sim-11`) in a `4 x 3` grid (`lat = round(40.5897 + 0.004 * (i // 4), 5)`, `lon = round(49.6686 + 0.005 * (i % 4), 5)`).
- **Live-only layout and mobility:** `run_live` rejection-samples a non-grid layout inside central Baku (`40.3720–40.3810`, `49.8250–49.8460`; center `40.3765, 49.8355`) with at least two neighbors within `550 m` and `60 m` minimum initial separation. It chooses four mobile nodes by default (`--mobile`) with a `150 m` anchor leash; `--seed` reproduces a run, while an omitted seed is generated per run. Center and bounds are configurable through the `--center-lat`, `--center-lon`, `--lat-min`, `--lat-max`, `--lon-min`, and `--lon-max` options or corresponding `LIVE_*` environment variables. Live plume membership is recalculated from current positions within `650 m`.
- **Zones (`i % 4`):** `highway (0.80, 68)`, `industrial (0.75, 62)`, `residential (0.95, 42)`, `park (1.00, 28)`.
- **Virtual clock & curves:** Advance a virtual UTC clock by `5 s` per step regardless of `--speed` wall-clock sleep (`5.0 / speed`); the event schedule and generated data do not depend on `--speed`. Compute `08:30` and `18:00` rush-hour Gaussian peaks in `ZoneInfo("Asia/Baku")`. The diurnal temperature curve uses continuous time (`hour + minute/60 + second/3600`). Scale `gas_voltage = min(2.50, max(0.0, gas_ratio * 2.00))` before mapping `0–2.50 V` to `0–4095` ADC counts; `gas_ratio = 1.0` gives `2.00 V` and `3276` counts. Clamp ordinary gas synthesis to `[0, 1.20]`; `gas_ratio = 1.25` is reserved for the rail-fault profile and maps to the `4095` ADC rail. Enforce `noise_peak >= noise_idx` on bursts.
- **Gas-ratio synthesis:** Start from the zone `base_gas_ratio`, subtract `0.08 * rush_intensity`, add Gaussian noise with standard deviation `0.012`, and clamp to `[0, 1.20]`. No physical `$R_0$` sensor calculation is implemented by the simulator.
- **Additive event profiles:** Event effect deltas are sampled once per active simulation step and reused across affected nodes, scaled by each node's attenuation. Heavy traffic adds `Uniform(10, 18) dB` to `noise_idx` and subtracts `Uniform(0.06, 0.12)` from `gas_ratio`. Combustion multiplies the node's background `gas_ratio` by `Uniform(0.55, 0.70)` and adds `Uniform(2, 4) °C` to `temp`. Horn/siren events leave gas and `noise_idx` unchanged and set `noise_peak = noise_idx + Uniform(22, 35)`. General multivariate anomalies add `Uniform(8, 15) °C` to `temp`, `Uniform(15, 25)` to `rh`, and `Uniform(4, 8) dB` to `noise_idx`.
- **Spatial events:** About 20% of Combustion and Heavy traffic events are local single-node events (`local: true`). Other such events select a primary node and affect only orthogonal nodes within `450 m`; attenuation is `max(0, 1 - distance_m/900)`. The label's `nodes` list includes the primary and every affected neighbor. Diagonal nodes are outside the radius. Horn/siren, General multivariate anomaly, Hardware/sensor fault, and Humidity/thermal drift never propagate. Heavy traffic event start and end timestamps are restricted to `07:00` through `21:59:59` in `ZoneInfo("Asia/Baku")`.
- **Additional dataset-only event classes:** When `--events >= 40`, seed exactly 9 Hardware / sensor fault events (3 each of subtype `flatline`, `rail`, and `temp_spike`) and 9 Humidity / thermal drift events; split remaining slots approximately evenly across the original four classes. When `--events < 40`, generate only the original four classes. Hardware faults and humidity/thermal drift are single-node and never appear in `run_live`. Flatline holds `gas_raw` and `noise_idx` constant for at least 12 ticks; rail pins `gas_ratio=1.25` and `gas_raw=4095`; temp_spike adds `15 °C` to `temp`. Humidity / thermal drift sets `rh` to `Uniform(88, 95)` and decreases `gas_ratio` linearly by `0.10` over 24–48 ticks.
- **Datasets:**
    - Training (7 full days, Mon–Sun): `python sim.py dataset --days 7 --start 2026-11-23T00:00:00Z --seed 100 --events 0 --out data/train_data.jsonl`
    - Evaluation (1 day, 50 seeded events): `python sim.py dataset --days 1 --start 2026-12-01T00:00:00Z --seed 42 --events 50 --out data/test_data.jsonl --labels data/test_labels.json`
- **`test_labels.json` entry schema:** `{"event_id": 1, "label": "Combustion / chemical fumes", "nodes": ["sim-00", "sim-01", "sim-04"], "local": false, "start_ts": "...", "end_ts": "..."}`; Hardware / sensor fault entries also include `"subtype"` (`flatline`, `rail`, or `temp_spike`).

### Offline Evaluation Protocol (`eval.py`)

- **Training and isolation:** `eval.py` calls `detector.fit_baselines(--train)` (default `data/train_data.jsonl`) and installs the returned L3 quarter-hour baselines, L4 model, and threshold in detector memory. L3 uses all eligible training rows in file order with buckets capped at `300`; only L4 fitting and threshold calibration use a deterministic sample of at most `50,000` rows (`random.Random(42)`). Evaluation is deterministic and never reads, loads, creates, or overwrites `data/detector_baseline.joblib`. `initialize_detector` uses this same fitting function when no compatible cache is available and ignores cache entries with L3 keys of a length other than four.
- **Target expansion:** Every entry in `--labels` (default `data/test_labels.json`) expands each `nodes` value into exactly one ground-truth target `(event_id, node_id, label, start_ts, end_ts)`. Event IDs are retained for traceability; target order follows label-list order and then `nodes` list order.
- **Timestamp and replay order:** ISO-8601 timestamps are accepted only as timezone-aware UTC values. `--test` packets are replayed in ascending `(ts, node_id, seq)` timestamp order, with `replay_mode=True`. Sequences that evaluate as `duplicate` produce no positive result.
- **Episode merging:** Predictions are grouped by `node_id`. A prediction is non-`Normal` when `event_label != "Normal"`.
  - **Table 1:** Consecutive non-`Normal` predictions on the same node that are separated by no more than `15 s` merge into one episode `[first_ts, last_ts]`, across all non-`Normal` event labels. A `Normal` prediction ends a binary episode.
  - **Table 2:** Consecutive predictions with the same `event_label` on the same node that are separated by no more than `15 s` merge into one episode `[first_ts, last_ts]`. `Normal` predictions and event-label changes end an episode.
- **Interval overlap matching:** Expand target intervals to `[start_ts - 15 s, end_ts + 15 s]`, inclusive at both endpoints. A target is a true positive (TP) if at least one unused predicted episode on the same `node_id` overlaps that expanded interval. Table 1 matching is label-agnostic. Table 2 additionally requires `episode.event_label == target.label`.
- **Episode and target accounting:** An episode that does not match an unmatched target is a false positive (FP). A target that has no matching episode is a false negative (FN). Episode-to-target matching is one-to-one.
- **Reported metrics:** `Precision = TP / (TP + FP)` and `Recall = TP / (TP + FN)`, with a denominator of zero reported as `0.0`; `F1 = 2PR / (P + R)` with a denominator of zero reported as `0.0`. False Alarms per node-day is `FP / (num_nodes * test_days)`, where `num_nodes` is the number of distinct `node_id` values in `--test` and `test_days` is the number of distinct UTC calendar dates in `--test`. Mean Detection Delay is the mean of `max(0, first_matching_packet_ts - start_ts)` in seconds across matched targets, or `0.0` when no target is matched.
- **Table 1 configs:**
  - **Config A (L1 Thresholds):** Replay the full detector, but count a packet as positive only when `"L1"` is present in `triggered_layers`.
  - **Config B (L2 Rolling MAD):** Replay the full detector, but count a packet as positive only when `"L2"` is present in `triggered_layers`.
  - **Config C (L3 Contextual):** Replay the full detector, but count a packet as positive only when `"L3"` is present in `triggered_layers`.
  - **Config D (Full L0–L5 Pipeline):** Replay the full detector and count packets whose `event_label != "Normal"` as positive.
- **Table 2:** Use Config D predictions only. Report per-class Precision, Recall, F1, and False Alarms per node-day for every ground-truth class present in `--labels` plus any predicted non-`Normal` class. For each class, false alarms are unmatched predicted episodes of that class. A confusion matrix is the count of targets matched to predicted episodes of each row/column class, with ground-truth labels as rows and predicted labels as columns.
  - **Confusion matrix assignment:** For each ground-truth target, inspect Config D predicted episodes that overlap `[start_ts - 15 s, end_ts + 15 s]`. Assign the target to the predicted episode label of the episode with the earliest `start_ts`; if episodes tie on `start_ts`, assign the target to the longest episode. If no predicted episode overlaps, assign the target to `None`. Rows are all ground-truth labels from `--labels`; columns are all Config D predicted non-`Normal` labels plus `None`. This assignment is diagnostic only and does not change Table 1 or per-class TP/FP/FN matching.

### Offline Evaluation Diagnosis (`eval.py --diagnose`)

- **Missed-target diagnosis:** A target is reported only if Config B has a matching binary episode and Config D has no matching binary episode for the same target. For each reported target, print `event_id`, `node_id`, `label`, and every test packet in `[start_ts - 15 s, end_ts + 15 s]`, showing its UTC timestamp, triggered `L0`–`L5` layer set, and returned `event_label`. The count of reported targets whose packets have fired detector layers but whose packet `event_label` is `Normal` is printed separately.
- **False-alarm attribution:** Each Config D false-positive episode is a predicted episode that remains unmatched under Table 1 binary matching. Print episode label, node, UTC start hour, node zone (`index % 4` from `sim-{index}`), and layer set. Aggregate false positives by `(predicted_label, layer_set)`, by node zone, and by UTC hour.
- **L2 channel attribution:** Channel-level L2 attribution is reported only when `process_packet` exposes individual channel flags. The current result exposes only `triggered_layers`, so `--diagnose` does not infer or report per-channel L2 channels from sensor values.
