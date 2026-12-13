"use strict";

const state = {
  map: null,
  InfoWindow: null,
  AdvancedMarkerElement: null,
  readings: [],
  events: [],
  markers: new Map(),
  trails: [],
  historyStart: null,
  historyEnd: null,
  selectedTime: null,
  layer: "gas_ratio",
  filter: "all",
  playbackTimer: null,
  ws: null,
  reconnectTimer: null,
  refreshTimer: null,
};

const $ = (selector) => document.querySelector(selector);
const BAKU_TIME = new Intl.DateTimeFormat("en-GB", {
  timeZone: "Asia/Baku",
  day: "2-digit",
  month: "short",
  hour: "2-digit",
  minute: "2-digit",
  hour12: false,
});
const BAKU_REPLAY_TIME = new Intl.DateTimeFormat("en-GB", {
  timeZone: "Asia/Baku",
  day: "2-digit",
  month: "short",
  year: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
  hour12: false,
  timeZoneName: "short",
});

function showError(message) {
  const banner = $("#error-banner");
  banner.textContent = message;
  banner.hidden = false;
}

function hideError() {
  $("#error-banner").hidden = true;
}

function setConnectionStatus(live) {
  const pill = $("#connection-status");
  pill.classList.toggle("live", live);
  $("#connection-label").textContent = live ? "Live" : "Reconnecting";
}

async function loadGoogleMaps(apiKey) {
  if (!apiKey) {
    throw new Error("Google Maps API key is missing. Set GOOGLE_MAPS_API_KEY in .env.");
  }
  const script = document.createElement("script");
  const params = new URLSearchParams({ key: apiKey, v: "weekly" });
  script.src = `https://maps.googleapis.com/maps/api/js?${params.toString()}`;
  script.async = true;
  const loaded = new Promise((resolve, reject) => {
    script.addEventListener("load", resolve, { once: true });
    script.addEventListener("error", () => reject(new Error("Google Maps could not be loaded.")), { once: true });
  });
  document.head.append(script);
  await loaded;
  const [{ Map, InfoWindow }, { AdvancedMarkerElement }] = await Promise.all([
    google.maps.importLibrary("maps"),
    google.maps.importLibrary("marker"),
  ]);
  return { Map, InfoWindow, AdvancedMarkerElement };
}

function numericAverage(items, field) {
  const values = items.map((item) => Number(item[field])).filter(Number.isFinite);
  return values.length ? values.reduce((total, value) => total + value, 0) / values.length : null;
}

function currentReadings(at = state.selectedTime) {
  const latest = new Map();
  for (const reading of state.readings) {
    const ts = Date.parse(reading.ts);
    if (!Number.isFinite(ts) || (at !== null && ts > at)) continue;
    const previous = latest.get(reading.node_id);
    if (!previous || Date.parse(previous.ts) < ts) latest.set(reading.node_id, reading);
  }
  return [...latest.values()].filter((reading) => {
    if (state.filter === "hero") return reading.node_id === "hero-01";
    if (state.filter === "simulated") return Boolean(reading.sim);
    return true;
  });
}

function formatValue(value, digits = 1) {
  return value === null || value === undefined || !Number.isFinite(Number(value))
    ? "—"
    : Number(value).toFixed(digits);
}

function formatTime(value) {
  return value ? BAKU_TIME.format(new Date(value)) : "—";
}

function anomalyOf(reading) {
  return Boolean(reading.is_fault) || (reading.event_label && reading.event_label !== "Normal");
}

function displayLayer() {
  const noise = state.layer === "noise_idx";
  $("#legend-title").textContent = noise ? "Noise level" : "Air quality ratio";
  $("#legend-unit").textContent = noise ? "dB index" : "ratio";
  $("#legend-ticks").innerHTML = noise
    ? "<span>Quiet</span><span>Elevated</span><span>Loud</span>"
    : "<span>Low</span><span>Typical</span><span>High</span>";
  $("#kpi-air").textContent = formatValue(numericAverage(currentReadings(), "gas_ratio"), 2);
  $("#kpi-noise").textContent = formatValue(numericAverage(currentReadings(), "noise_idx"));
}

function markerContent(reading) {
  const root = document.createElement("div");
  root.className = `marker${reading.sim ? " simulated" : ""}${anomalyOf(reading) ? " anomaly" : ""}`;
  const label = document.createElement("span");
  label.textContent = reading.node_id === "hero-01" ? "H" : reading.node_id.replace("sim-", "");
  root.append(label);
  return root;
}

function infoContent(reading) {
  const card = document.createElement("div");
  card.className = "info-card";
  const title = document.createElement("div");
  title.className = "info-card-title";
  title.textContent = `${reading.node_id}${anomalyOf(reading) ? " · Alert" : ""}`;
  card.append(title);
  const grid = document.createElement("div");
  grid.className = "info-card-grid";
  const fields = [
    ["Air ratio", formatValue(reading.gas_ratio, 2)],
    ["Noise", `${formatValue(reading.noise_idx)} dB`],
    ["Temperature", `${formatValue(reading.temp)} °C`],
    ["Humidity", `${formatValue(reading.rh)}%`],
    ["Updated", formatTime(reading.ts)],
    ["Status", reading.is_fault ? "Sensor fault" : (reading.event_label || "Normal")],
  ];
  for (const [label, value] of fields) {
    const cell = document.createElement("div");
    cell.className = "info-cell";
    const small = document.createElement("small");
    small.textContent = label;
    const strong = document.createElement("strong");
    strong.textContent = value;
    cell.append(small, strong);
    grid.append(cell);
  }
  card.append(grid);
  return card;
}

function updateMarkers(readings) {
  const visible = new Set();
  for (const reading of readings) {
    const lat = Number(reading.lat);
    const lng = Number(reading.lon);
    if (!Number.isFinite(lat) || !Number.isFinite(lng) || reading.fix === false || reading.fix === 0) continue;
    visible.add(reading.node_id);
    const position = { lat, lng };
    let marker = state.markers.get(reading.node_id);
    if (!marker) {
      marker = new state.AdvancedMarkerElement({
        map: state.map,
        position,
        title: reading.node_id,
        content: markerContent(reading),
      });
      marker.addListener("click", () => {
        const latest = currentReadings().find((item) => item.node_id === reading.node_id) || reading;
        state.infoWindow.setContent(infoContent(latest));
        state.infoWindow.open({ map: state.map, anchor: marker });
      });
      state.markers.set(reading.node_id, marker);
    } else {
      marker.position = position;
      marker.content = markerContent(reading);
    }
    marker.title = `${reading.node_id}${anomalyOf(reading) ? " · Alert" : ""}`;
  }
  for (const [nodeId, marker] of state.markers) {
    if (!visible.has(nodeId)) {
      marker.map = null;
      state.markers.delete(nodeId);
    } else {
      marker.map = state.map;
    }
  }
}

function removeTrails() {
  for (const trail of state.trails) trail.setMap(null);
  state.trails = [];
}

function updateTrails() {
  removeTrails();
  const points = [];
  for (const reading of state.readings) {
    if (
      reading.node_id !== "hero-01"
      || reading.mode !== "mobile"
      || reading.fix !== true
      || reading.lat === null
      || reading.lat === undefined
      || reading.lon === null
      || reading.lon === undefined
      || reading[state.layer] === null
      || reading[state.layer] === undefined
    ) continue;
    const lat = Number(reading.lat);
    const lng = Number(reading.lon);
    const ts = Date.parse(reading.ts);
    if (!Number.isFinite(lat) || !Number.isFinite(lng) || !Number.isFinite(ts)) continue;
    if (state.selectedTime !== null && ts > state.selectedTime) continue;
    const value = Number(reading[state.layer]);
    points.push({ lat, lng, ts, value });
  }
  points.sort((a, b) => a.ts - b.ts);
  for (let index = 1; index < points.length; index += 1) {
    const previous = points[index - 1];
    const current = points[index];
    if (current.ts - previous.ts > 5 * 60 * 1000) continue;
    const value = (previous.value + current.value) / 2;
    if (!Number.isFinite(value)) continue;
    const segment = new google.maps.Polyline({
      map: state.map,
      path: [{ lat: previous.lat, lng: previous.lng }, { lat: current.lat, lng: current.lng }],
      strokeColor: channelColor(value),
      strokeOpacity: 0.75,
      strokeWeight: 4,
      clickable: false,
    });
    state.trails.push(segment);
  }
}

function channelColor(value) {
  if (state.layer === "noise_idx") {
    const normalized = Math.max(0, Math.min(1, (value - 25) / 60));
    return normalized < 0.35 ? "#4cae89" : normalized < 0.65 ? "#d2c75b" : normalized < 0.82 ? "#ec9a48" : "#d9514c";
  }
  const normalized = Math.max(0, Math.min(1, (value - 0.45) / 0.55));
  return normalized < 0.3 ? "#d9514c" : normalized < 0.62 ? "#ec9a48" : normalized < 0.83 ? "#d2c75b" : "#4cae89";
}

function updateSurface(readings) {
  state.map.data.forEach((feature) => state.map.data.remove(feature));
  const samples = readings
    .filter((reading) => (
      reading.lat !== null
      && reading.lat !== undefined
      && reading.lon !== null
      && reading.lon !== undefined
      && reading[state.layer] !== null
      && reading[state.layer] !== undefined
      && reading.fix !== false
      && reading.fix !== 0
    ))
    .map((reading) => ({
      lat: Number(reading.lat),
      lng: Number(reading.lon),
      value: Number(reading[state.layer]),
    }))
    .filter((item) => Number.isFinite(item.lat) && Number.isFinite(item.lng) && Number.isFinite(item.value));
  if (!samples.length) return;

  const cellMeters = 75;
  const latitudeStep = cellMeters / 111320;
  const longitudeStep = cellMeters / (111320 * Math.cos(samples[0].lat * Math.PI / 180));
  const bounds = {
    minLat: Math.min(...samples.map((sample) => sample.lat)) - 650 / 111320,
    maxLat: Math.max(...samples.map((sample) => sample.lat)) + 650 / 111320,
    minLng: Math.min(...samples.map((sample) => sample.lng)) - 650 / (111320 * Math.cos(samples[0].lat * Math.PI / 180)),
    maxLng: Math.max(...samples.map((sample) => sample.lng)) + 650 / (111320 * Math.cos(samples[0].lat * Math.PI / 180)),
  };
  const features = [];
  for (let lat = bounds.minLat; lat < bounds.maxLat; lat += latitudeStep) {
    for (let lng = bounds.minLng; lng < bounds.maxLng; lng += longitudeStep) {
      const center = { lat: lat + latitudeStep / 2, lng: lng + longitudeStep / 2 };
      let weighted = 0;
      let totalWeight = 0;
      for (const sample of samples) {
        const dy = (sample.lat - center.lat) * 111320;
        const dx = (sample.lng - center.lng) * 111320 * Math.cos(center.lat * Math.PI / 180);
        const distance = Math.hypot(dx, dy);
        if (distance > 650) continue;
        const weight = 1 / Math.max(distance * distance, 1);
        weighted += (state.layer === "noise_idx" ? 10 ** (sample.value / 10) : sample.value) * weight;
        totalWeight += weight;
      }
      if (!totalWeight) continue;
      const interpolated = weighted / totalWeight;
      const value = state.layer === "noise_idx" ? 10 * Math.log10(interpolated) : interpolated;
      features.push({
        type: "Feature",
        properties: { color: channelColor(value) },
        geometry: {
          type: "Polygon",
          coordinates: [[
            [lng, lat],
            [lng + longitudeStep, lat],
            [lng + longitudeStep, lat + latitudeStep],
            [lng, lat + latitudeStep],
            [lng, lat],
          ]],
        },
      });
    }
  }
  if (features.length) state.map.data.addGeoJson({ type: "FeatureCollection", features });
  state.map.data.setStyle((feature) => ({
    fillColor: feature.getProperty("color"),
    fillOpacity: 0.23,
    strokeColor: feature.getProperty("color"),
    strokeOpacity: 0.12,
    strokeWeight: 0.5,
    clickable: false,
  }));
}

function updateSummary(readings) {
  const allLatest = currentReadings(null);
  $("#kpi-nodes").textContent = String(readings.length);
  $("#kpi-air").textContent = formatValue(numericAverage(readings, "gas_ratio"), 2);
  $("#kpi-noise").textContent = formatValue(numericAverage(readings, "noise_idx"));
  const activeEvents = allLatest.filter(anomalyOf).length;
  $("#kpi-events").textContent = String(activeEvents);
  $("#map-subheading").textContent = readings.length
    ? `${readings.length} node${readings.length === 1 ? "" : "s"} · ${state.selectedTime === null ? "current readings" : "historical view"}`
    : "No positioned nodes in this time range";
}

function renderMapData() {
  const readings = currentReadings();
  updateMarkers(readings);
  updateTrails();
  updateSurface(readings);
  updateSummary(readings);
  displayLayer();
}

function eventTime(event) {
  return event.start_ts || event.ts || event.end_ts;
}

function renderLog() {
  const list = $("#log-list");
  const events = [...state.events].sort((a, b) => Date.parse(eventTime(b)) - Date.parse(eventTime(a)));
  $("#event-count").textContent = String(events.length);
  $("#kpi-events").textContent = String(events.length);
  list.replaceChildren();
  if (!events.length) {
    const empty = document.createElement("div");
    empty.className = "empty-log";
    empty.textContent = "No events or faults recorded in the last 24 hours.";
    list.append(empty);
    return;
  }
  for (const event of events.slice(0, 100)) {
    const item = document.createElement("button");
    item.type = "button";
    item.className = "log-item";
    item.style.width = "100%";
    item.style.borderTop = "0";
    item.style.borderRight = "0";
    item.style.borderLeft = "0";
    item.style.background = "transparent";
    item.style.textAlign = "left";
    const mark = document.createElement("span");
    mark.className = `event-mark${event.severity === "high" ? " fault" : ""}`;
    const copy = document.createElement("span");
    copy.className = "event-copy";
    const meta = document.createElement("span");
    meta.className = "event-meta";
    const time = document.createElement("span");
    time.textContent = formatTime(eventTime(event));
    const severity = document.createElement("span");
    severity.textContent = event.severity === "high" ? "FAULT" : "EVENT";
    meta.append(time, severity);
    const title = document.createElement("span");
    title.className = "event-title";
    title.textContent = event.event_label || "Environmental alert";
    const node = document.createElement("span");
    node.className = "event-node";
    node.textContent = `${event.node_id}${event.sim ? " · Simulated" : ""}`;
    copy.append(meta, title, node);
    item.append(mark, copy);
    item.addEventListener("click", () => focusEvent(event));
    list.append(item);
  }
}

function focusEvent(event) {
  const lat = Number(event.lat);
  const lng = Number(event.lon);
  if (!Number.isFinite(lat) || !Number.isFinite(lng)) {
    showError(`No GPS position is available for ${event.node_id}.`);
    window.setTimeout(hideError, 3500);
    return;
  }
  state.map.panTo({ lat, lng });
  state.map.setZoom(Math.max(state.map.getZoom() || 13, 16));
  const marker = state.markers.get(event.node_id);
  if (marker) {
    state.infoWindow.setContent(infoContent({
      ...event,
      ts: eventTime(event),
      event_label: event.event_label,
      gas_ratio: null,
      noise_idx: null,
      temp: null,
      rh: null,
    }));
    state.infoWindow.open({ map: state.map, anchor: marker });
  }
}

function mergeReading(reading) {
  if (!reading || typeof reading !== "object" || !reading.node_id || !reading.ts) return;
  const timestamp = Date.parse(reading.ts);
  if (!Number.isFinite(timestamp)) return;
  const bucket = Math.floor(timestamp / 60000) * 60000;
  const bucketTime = new Date(bucket).toISOString().replace(/\.\d{3}Z$/, "Z");
  const index = state.readings.findIndex((item) => item.node_id === reading.node_id && item.ts === bucketTime);
  const normalized = { ...reading, ts: bucketTime };
  if (index >= 0) state.readings[index] = { ...state.readings[index], ...normalized };
  else state.readings.push(normalized);
  state.readings = state.readings.filter((item) => Date.parse(item.ts) >= Date.now() - 24 * 60 * 60 * 1000);
}

function connectWebSocket() {
  if (state.ws && (state.ws.readyState === WebSocket.OPEN || state.ws.readyState === WebSocket.CONNECTING)) return;
  const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
  const socket = new WebSocket(`${protocol}//${window.location.host}/ws`);
  state.ws = socket;
  socket.addEventListener("open", () => {
    setConnectionStatus(true);
    hideError();
  });
  socket.addEventListener("message", (message) => {
    let packet;
    try {
      packet = JSON.parse(message.data);
    } catch (error) {
      console.error("Ignoring invalid telemetry message", error);
      return;
    }
    mergeReading(packet);
    if (packet.event_label && packet.event_label !== "Normal" || packet.is_fault) {
      state.events.unshift({
        ...packet,
        start_ts: packet.ts,
        end_ts: packet.ts,
        severity: packet.is_fault ? "high" : "medium",
      });
      state.events = state.events.slice(0, 200);
      renderLog();
    }
    if (state.selectedTime === null) renderMapData();
  });
  socket.addEventListener("close", () => {
    setConnectionStatus(false);
    state.reconnectTimer = window.setTimeout(connectWebSocket, 2500);
  });
  socket.addEventListener("error", () => socket.close());
}

function updateReplayReadout(value = state.selectedTime) {
  $("#timeline-current").textContent = BAKU_REPLAY_TIME.format(
    new Date(value === null ? Date.now() : value),
  );
  $("#return-live").hidden = value === null;
}

function setSelectedTime(value) {
  state.selectedTime = value;
  updateReplayReadout(value);
  renderMapData();
}

function selectedTimeForSlider(value) {
  const range = $("#history-slider");
  const fraction = Math.max(0, Math.min(1, Number(value) / Number(range.max)));
  return state.historyStart + (state.historyEnd - state.historyStart) * fraction;
}

function setupControls() {
  document.querySelectorAll("[data-layer]").forEach((button) => {
    button.addEventListener("click", () => {
      state.layer = button.dataset.layer;
      document.querySelectorAll("[data-layer]").forEach((item) => {
        item.setAttribute("aria-pressed", String(item === button));
      });
      renderMapData();
    });
  });
  $("#node-filter").addEventListener("change", (event) => {
    state.filter = event.target.value;
    renderMapData();
  });
  $("#drawer-toggle").addEventListener("click", () => {
    const drawer = $("#log-drawer");
    const collapsed = drawer.classList.toggle("collapsed");
    $("#drawer-toggle").setAttribute("aria-expanded", String(!collapsed));
    $("#drawer-toggle").setAttribute("aria-label", collapsed ? "Expand event log" : "Collapse event log");
    $("#drawer-icon").innerHTML = collapsed
      ? '<path d="m6 12 4-4 4 4"></path>'
      : '<path d="m6 8 4 4 4-4"></path>';
  });
  $("#history-slider").addEventListener("input", (event) => {
    stopPlayback();
    const value = Number(event.target.value);
    setSelectedTime(value >= Number(event.target.max) ? null : selectedTimeForSlider(value));
  });
  $("#playback-toggle").addEventListener("click", () => {
    if (state.playbackTimer) {
      stopPlayback();
      return;
    }
    const slider = $("#history-slider");
    if (Number(slider.value) >= Number(slider.max)) slider.value = "0";
    setSelectedTime(selectedTimeForSlider(slider.value));
    $("#play-icon").innerHTML = '<path d="M4 3h3v10H4zm5 0h3v10H9z"></path>';
    $("#playback-toggle").setAttribute("aria-label", "Pause history");
    state.playbackTimer = window.setInterval(() => {
      const next = Math.min(Number(slider.max), Number(slider.value) + 1);
      slider.value = String(next);
      setSelectedTime(next >= Number(slider.max) ? null : selectedTimeForSlider(next));
      if (next >= Number(slider.max)) stopPlayback();
    }, 350);
  });
  $("#return-live").addEventListener("click", () => {
    stopPlayback();
    $("#history-slider").value = $("#history-slider").max;
    setSelectedTime(null);
  });
}

function stopPlayback() {
  if (state.playbackTimer) window.clearInterval(state.playbackTimer);
  state.playbackTimer = null;
  $("#play-icon").innerHTML = '<path d="M4 2.5v11l9-5.5z"></path>';
  $("#playback-toggle").setAttribute("aria-label", "Play history");
}

async function loadHistory() {
  const response = await fetch("/api/history");
  if (!response.ok) throw new Error(`History request failed (HTTP ${response.status}).`);
  const history = await response.json();
  state.historyStart = Date.parse(history.start_ts);
  state.historyEnd = Date.parse(history.end_ts);
  state.readings = Array.isArray(history.readings) ? history.readings : [];
  state.events = Array.isArray(history.events) ? history.events : [];
  const slider = $("#history-slider");
  if (state.selectedTime === null) {
    slider.value = slider.max;
  } else {
    const position = ((state.selectedTime - state.historyStart) / (state.historyEnd - state.historyStart)) * Number(slider.max);
    slider.value = String(Math.max(0, Math.min(Number(slider.max), position)));
  }
  updateReplayReadout();
  renderMapData();
  renderLog();
}

async function refreshSnapshot() {
  try {
    await loadHistory();
    hideError();
  } catch (error) {
    console.error("History refresh failed", error);
    showError(error.message || "Could not load telemetry history.");
  }
}

async function initialize() {
  setupControls();
  try {
    const configResponse = await fetch("/api/config");
    if (!configResponse.ok) throw new Error(`Configuration request failed (HTTP ${configResponse.status}).`);
    const config = await configResponse.json();
    const { Map, InfoWindow, AdvancedMarkerElement } = await loadGoogleMaps(config.google_maps_api_key);
    state.Map = Map;
    state.InfoWindow = InfoWindow;
    state.AdvancedMarkerElement = AdvancedMarkerElement;
    state.map = new Map($("#map"), {
      center: { lat: 40.5897, lng: 49.6686 },
      zoom: 13,
      mapId: config.map_id || undefined,
      mapTypeControl: false,
      streetViewControl: false,
      fullscreenControl: false,
      clickableIcons: false,
      gestureHandling: "greedy",
    });
    state.infoWindow = new InfoWindow({ maxWidth: 280 });
    await loadHistory();
    connectWebSocket();
    state.refreshTimer = window.setInterval(refreshSnapshot, 60000);
  } catch (error) {
    console.error("Dashboard initialization failed", error);
    showError(error.message || "The dashboard could not be initialized.");
    setConnectionStatus(false);
  }
}

initialize();
