"use strict";

performance.mark("anm:script-start");

const OFFLINE_AFTER_MS = 30000;
const NODE_IDLE_AFTER_MS = 10000;
const CONNECTION_LIVE_AFTER_MS = 5000;
const CONNECTION_WAITING_AFTER_MS = 7000;
const CONNECTION_OFFLINE_AFTER_MS = 15000;
const ACTIVE_EPISODE_MS = 20000;
const AIR_WARN_BELOW = 0.80;
const AIR_FAULT_BELOW = 0.60;
const NOISE_WARN_ABOVE = 70;
const NOISE_FAULT_ABOVE = 85;
const TRAIL_WINDOW_MS = 30 * 60 * 1000;
const TRAIL_SAMPLE_INTERVAL_MS = 30 * 1000;
const SHOW_NODE_TRAILS = false;
const TIMELINE_BUCKET_MS = 15 * 60 * 1000;
const TIMELINE_BUCKET_COUNT = 96;
const TIMELINE_THUMB_INSET_PX = 7;
const INITIAL_FIT_MAX_ZOOM = 15;
const HEATMAP_ALPHA = Object.freeze({ light: 0.23, dark: 0.32 });
const MARKER_DIMENSIONS = Object.freeze({
  fixed: Object.freeze({ width: 40, height: 48 }),
  mobile: Object.freeze({ width: 46, height: 56 }),
  real: Object.freeze({ width: 48, height: 56 }),
});
const NODE_CATEGORY_OPTIONS = Object.freeze([
  Object.freeze({ value: "real", label: "Real", summary: "Real" }),
  Object.freeze({ value: "mobile", label: "Mobile (sim)", summary: "Mobile" }),
  Object.freeze({ value: "fixed", label: "Fixed (sim)", summary: "Fixed" }),
]);
const ALL_NODE_CATEGORIES = Object.freeze(NODE_CATEGORY_OPTIONS.map(({ value }) => value));
const HEATMAP_ANCHORS = Object.freeze({
  gas_ratio: Object.freeze({ min: 0.45, max: 1.1 }),
  noise_idx: Object.freeze({ min: 25, max: 85 }),
});
const MAP_REVEAL_TIMEOUT_MS = 8000;
const COLOR_STOPS = Object.freeze([
  Object.freeze({ at: 0, color: "#440154" }),
  Object.freeze({ at: 0.25, color: "#3b528b" }),
  Object.freeze({ at: 0.5, color: "#21918c" }),
  Object.freeze({ at: 0.75, color: "#5ec962" }),
  Object.freeze({ at: 1, color: "#fde725" }),
]);

function markStartup(name) {
  const markName = `anm:${name}`;
  if (performance.getEntriesByName(markName, "mark").length) return;
  performance.mark(markName);
  if (name !== "script-start") {
    performance.measure(`anm:startup:${name}`, "anm:script-start", markName);
  }
}

const state = {
  map: null,
  Map: null,
  InfoWindow: null,
  AdvancedMarkerElement: null,
  mapId: undefined,
  readings: [],
  events: [],
  markers: new Map(),
  markerListeners: new Map(),
  markerAnimations: new Map(),
  markerTargets: new Map(),
  mapListeners: [],
  latestLiveReadings: new Map(),
  nodeStatuses: new Map(),
  locationSources: new Map(),
  initialBoundsFitted: false,
  initialBoundsFitScheduled: false,
  initialBoundsFrames: new Set(),
  mapInitialPaintPending: false,
  mapBaseReady: false,
  mapRevealRequested: false,
  mapRevealTimedOut: false,
  mapTilesLoaded: false,
  heatmapReady: false,
  mapReadyTimer: null,
  firstMapIdle: false,
  mapInteractionActive: false,
  surfaceRenderFrame: null,
  activePopup: null,
  heatmapOverlay: null,
  heatmapBuffer: null,
  heatmapDrawCount: 0,
  heatmapOpacity: null,
  trails: [],
  eventLaneDirty: true,
  coverageDirty: true,
  timelineCoverage: Array(TIMELINE_BUCKET_COUNT).fill(false),
  historyStart: null,
  historyEnd: null,
  historyLoaded: false,
  selectedTime: null,
  layer: "gas_ratio",
  nodeCategories: new Set(ALL_NODE_CATEGORIES),
  eventFilter: "all",
  playbackSpeed: 1,
  playbackTimer: null,
  ws: null,
  wsConnectedAt: null,
  lastMessageAt: null,
  connectionLost: false,
  reconnectTimer: null,
  statusTimer: null,
  nodeStatusPollTimer: null,
  themeMode: window.__anmThemeMode || "system",
  resolvedTheme: document.documentElement.dataset.theme || "light",
  legendExpanded: true,
  eventsOpen: false,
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
});
const BAKU_CLOCK_TIME = new Intl.DateTimeFormat("en-GB", {
  timeZone: "Asia/Baku",
  hour: "2-digit",
  minute: "2-digit",
  hour12: false,
});

function showError(message) {
  const banner = $("#error-banner");
  banner.textContent = message;
  banner.hidden = false;
}

function updateThemeChrome() {
  const visibleTheme = state.resolvedTheme === "dark" ? "Dark" : "Light";
  const nextTheme = state.resolvedTheme === "dark" ? "Light" : "Dark";
  const button = $("#theme-toggle");
  button.setAttribute("aria-label", `Switch to ${nextTheme} theme`);
  button.title = `Switch to ${nextTheme} theme`;
  $("#theme-label").textContent = visibleTheme;
  document.querySelectorAll(".theme-option").forEach((option) => {
    option.setAttribute("aria-checked", String(option.dataset.themeMode === state.themeMode));
  });
  document.querySelector('meta[name="theme-color"]').content =
    getComputedStyle(document.documentElement).getPropertyValue("--bg").trim();
}

function mapColorScheme() {
  const schemes = google.maps.ColorScheme;
  if (state.themeMode === "system") return schemes.FOLLOW_SYSTEM;
  return state.resolvedTheme === "dark" ? schemes.DARK : schemes.LIGHT;
}

function createMap(center = { lat: 40.3765, lng: 49.8355 }, zoom = 15) {
  return new state.Map($("#map"), {
    center,
    zoom,
    mapId: state.mapId,
    colorScheme: mapColorScheme(),
    mapTypeControl: false,
    streetViewControl: false,
    fullscreenControl: false,
    clickableIcons: false,
    gestureHandling: "greedy",
  });
}

function teardownMap() {
  for (const nodeId of state.markerAnimations.keys()) cancelMarkerAnimation(nodeId);
  if (state.surfaceRenderFrame !== null) {
    window.cancelAnimationFrame(state.surfaceRenderFrame);
    state.surfaceRenderFrame = null;
  }
  if (state.infoWindow) state.infoWindow.close();
  if (state.heatmapOverlay) {
    state.heatmapOverlay.setMap(null);
    state.heatmapOverlay = null;
  }
  state.heatmapBuffer = null;
  for (const listener of state.mapListeners) google.maps.event.removeListener(listener);
  state.mapListeners = [];
  for (const nodeId of state.markerListeners.keys()) removeMarkerListener(nodeId);
  for (const marker of state.markers.values()) marker.map = null;
  state.markers.clear();
  state.markerTargets.clear();
  removeTrails();
  if (state.map) {
    state.map.data.forEach((feature) => state.map.data.remove(feature));
    google.maps.event.clearInstanceListeners(state.map);
  }
  state.infoWindow = null;
  state.map = null;
}

function rebuildMap() {
  if (!state.map || !state.Map) return;
  const previousMap = state.map;
  const center = previousMap.getCenter();
  const zoom = previousMap.getZoom();
  const popup = state.activePopup;
  for (const frame of state.initialBoundsFrames) window.cancelAnimationFrame(frame);
  state.initialBoundsFrames.clear();
  state.initialBoundsFitScheduled = false;
  state.initialBoundsFitted = true;
  teardownMap();
  state.firstMapIdle = false;
  state.mapInteractionActive = true;
  state.mapTilesLoaded = false;
  state.heatmapReady = false;
  state.map = createMap(center, zoom);
  attachMapLifecycleListeners(state.map);
  installHeatmapOverlay();
  state.mapInitialPaintPending = false;
  state.infoWindow = createInfoWindow();
  renderMapData();
  if (popup) {
    const reading = popup.source === "event"
      ? popup.reading
      : currentReadings().find((item) => item.node_id === popup.nodeId) || popup.reading;
    openInfoWindow(reading, undefined, popup.source);
  }
}

function applyTheme(mode) {
  const previousTheme = state.resolvedTheme;
  state.themeMode = mode;
  const resolved = mode === "system"
    ? (window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light")
    : mode;
  state.resolvedTheme = resolved;
  document.documentElement.dataset.themeMode = mode;
  document.documentElement.dataset.theme = resolved;
  localStorage.setItem("anm-theme", mode);
  updateThemeChrome();
  if (state.heatmapOpacity === null) {
    $("#heatmap-opacity").value = String(Math.round(HEATMAP_ALPHA[resolved] * 100));
  }
  if (state.map && previousTheme !== resolved) rebuildMap();
}

function revealMapContent() {
  if (state.mapBaseReady) return;
  if (!state.mapRevealRequested) return;
  if (!state.mapRevealTimedOut && (!state.mapTilesLoaded || !state.heatmapReady)) return;
  state.mapBaseReady = true;
  if (state.mapReadyTimer !== null) {
    window.clearTimeout(state.mapReadyTimer);
    state.mapReadyTimer = null;
  }
  $(".workspace").classList.add("map-ready");
  const loading = $("#map-loading");
  loading.classList.add("is-dismissed");
  window.setTimeout(() => {
    loading.hidden = true;
  }, 220);
  markStartup("map-content-revealed");
}

function requestMapContentReveal() {
  if (state.mapBaseReady) return;
  state.mapRevealRequested = true;
  if (state.map) renderMapData();
  revealMapContent();
}

function attachMapLifecycleListeners(map) {
  state.mapListeners.push(map.addListener("tilesloaded", () => {
    markStartup("first-tilesloaded");
    state.mapTilesLoaded = true;
    requestMapContentReveal();
  }));
  state.mapListeners.push(map.addListener("idle", () => {
    if (!state.firstMapIdle) markStartup("first-tiles-idle");
    state.firstMapIdle = true;
    if (state.initialBoundsFitScheduled) {
      state.mapInteractionActive = true;
      return;
    }
    state.mapInteractionActive = false;
    if (state.mapRevealRequested && !state.mapInitialPaintPending) {
      updateMarkers(currentReadings());
    }
    scheduleSurfaceUpdate();
    revealMapContent();
  }));
  state.mapListeners.push(map.addListener("dragstart", () => {
    state.mapInteractionActive = true;
  }));
  state.mapListeners.push(map.addListener("zoom_changed", () => {
    state.mapInteractionActive = true;
  }));
}

function startMapRevealDeadline() {
  state.mapReadyTimer = window.setTimeout(() => {
    markStartup("map-reveal-timeout");
    state.mapRevealTimedOut = true;
    requestMapContentReveal();
  }, MAP_REVEAL_TIMEOUT_MS);
}

function hideError() {
  $("#error-banner").hidden = true;
}

function formatElapsedTime(ageMs) {
  const elapsedMs = Math.max(0, ageMs);
  if (elapsedMs < 60000) return `${Math.floor(elapsedMs / 1000)}s ago`;
  if (elapsedMs < 60 * 60 * 1000) return `${Math.round(elapsedMs / 60000)}m ago`;
  return `${Math.round(elapsedMs / (60 * 60 * 1000))}h ago`;
}

function setConnectionStatus(disconnected = false) {
  if (disconnected) state.connectionLost = true;
  const pill = $("#connection-status");
  const connected = state.ws && state.ws.readyState === WebSocket.OPEN;
  pill.classList.remove("live", "waiting", "idle", "offline", "disconnected", "connecting");
  if (connected) {
    state.connectionLost = false;
    const hasTelemetry = state.lastMessageAt !== null;
    const activityAt = hasTelemetry ? state.lastMessageAt : state.wsConnectedAt;
    const age = activityAt === null ? null : Date.now() - activityAt;
    if (hasTelemetry && age <= CONNECTION_LIVE_AFTER_MS) {
      pill.classList.add("live");
      $("#connection-label").textContent = "Live";
      pill.title = "";
    } else if (age === null || age <= CONNECTION_WAITING_AFTER_MS) {
      pill.classList.add("waiting");
      $("#connection-label").textContent = age === null
        ? "Waiting · for telemetry"
        : `Waiting · ${formatElapsedTime(age)}`;
      pill.title = "";
    } else if (age < CONNECTION_OFFLINE_AFTER_MS) {
      pill.classList.add("idle");
      $("#connection-label").textContent = `Idle · ${formatElapsedTime(age)}`;
      pill.title = "";
    } else {
      pill.classList.add("offline");
      $("#connection-label").textContent = `Offline · ${formatElapsedTime(age)}`;
      pill.title = "No telemetry has arrived within 15 seconds.";
    }
    return;
  }
  if (state.connectionLost || (state.ws && state.ws.readyState === WebSocket.CLOSED)) {
    pill.classList.add("disconnected");
    $("#connection-label").textContent = "Disconnected";
    pill.title = "The telemetry WebSocket is disconnected.";
  } else {
    pill.classList.add("connecting");
    $("#connection-label").textContent = "Connecting";
    pill.title = "Connecting to the telemetry WebSocket.";
  }
}

async function loadGoogleMaps(apiKey) {
  if (!apiKey) {
    throw new Error("Google Maps API key is missing. Set GOOGLE_MAPS_API_KEY in .env.");
  }
  const script = document.createElement("script");
  const callbackName = "__anmGoogleMapsLoaded";
  const params = new URLSearchParams({
    key: apiKey,
    v: "weekly",
    loading: "async",
    callback: callbackName,
  });
  script.src = `https://maps.googleapis.com/maps/api/js?${params.toString()}`;
  script.async = true;
  let loadTimeout;
  const loaded = new Promise((resolve, reject) => {
    const fail = () => {
      window.clearTimeout(loadTimeout);
      delete window[callbackName];
      reject(new Error("Google Maps could not be loaded."));
    };
    window[callbackName] = () => {
      window.clearTimeout(loadTimeout);
      delete window[callbackName];
      resolve();
    };
    script.addEventListener("error", fail, { once: true });
    loadTimeout = window.setTimeout(fail, 15000);
  });
  document.head.append(script);
  await loaded;
  markStartup("maps-script-loaded");
  const [{ Map, InfoWindow }, { AdvancedMarkerElement }] = await Promise.all([
    google.maps.importLibrary("maps"),
    google.maps.importLibrary("marker"),
  ]);
  markStartup("maps-api-loaded");
  return { Map, InfoWindow, AdvancedMarkerElement };
}

function numericAverage(items, field) {
  const values = items
    .map((item) => item[field])
    .filter((value) => value !== null && value !== undefined && value !== "")
    .map(Number)
    .filter(Number.isFinite);
  return values.length ? values.reduce((total, value) => total + value, 0) / values.length : null;
}

function referenceTime() {
  return state.selectedTime === null ? Date.now() : state.selectedTime;
}

function nodeSelected(nodeId, fallback = null) {
  if (state.nodeCategories.size === NODE_CATEGORY_OPTIONS.length) return true;
  if (state.nodeCategories.size === 0) return false;
  const reference = referenceTime();
  let latest = null;
  let latestTimestamp = -Infinity;
  for (const reading of state.readings) {
    if (reading.node_id !== nodeId) continue;
    const timestamp = Date.parse(reading.ts);
    if (Number.isFinite(timestamp) && timestamp <= reference && timestamp > latestTimestamp) {
      latest = reading;
      latestTimestamp = timestamp;
    }
  }
  if (!latest) {
    latest = fallback || state.readings.find((reading) => reading.node_id === nodeId) || null;
  }
  if (!latest) return false;
  if (latest.sim === false) return state.nodeCategories.has("real");
  if (latest.sim === true && latest.mode === "mobile") return state.nodeCategories.has("mobile");
  if (latest.sim === true && latest.mode === "fixed") return state.nodeCategories.has("fixed");
  return false;
}

function currentReadings(at = state.selectedTime) {
  const latest = new Map();
  for (const reading of state.readings) {
    const ts = Date.parse(reading.ts);
    if (!Number.isFinite(ts) || (at !== null && ts > at)) continue;
    const previous = latest.get(reading.node_id);
    if (!previous || Date.parse(previous.ts) < ts) latest.set(reading.node_id, reading);
  }
  if (at === null) {
    for (const reading of state.latestLiveReadings.values()) {
      latest.set(reading.node_id, reading);
    }
  }
  return [...latest.values()].filter((reading) => {
    return nodeSelected(reading.node_id, reading);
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

function relativeTime(value) {
  const timestamp = Date.parse(value);
  if (!Number.isFinite(timestamp)) return "—";
  const minutes = Math.round((referenceTime() - timestamp) / 60000);
  if (minutes < 1) return "Just now";
  if (minutes < 60) return `${minutes}m ago`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h ago`;
  return `${Math.floor(hours / 24)}d ago`;
}

function nodeStatus(reading, episodes, layer, nowMs) {
  const ageMs = Number.isFinite(reading.liveReceivedAtMs)
    ? nowMs - reading.liveReceivedAtMs
    : nowMs - Date.parse(reading.ts);
  const availability = reading.availability
    || (!Number.isFinite(ageMs) || ageMs > OFFLINE_AFTER_MS
      ? "offline"
      : ageMs > NODE_IDLE_AFTER_MS ? "idle" : "live");
  if (availability === "offline") return { level: "offline", reason: "offline" };
  if (availability === "idle") return { level: "idle", reason: "no live reading within 10 s" };

  const activeEpisodes = episodes.filter((event) => {
    if (event.node_id !== reading.node_id) return false;
    const start = Date.parse(event.start_ts || event.ts || event.end_ts);
    const end = Date.parse(event.end_ts || event.ts || event.start_ts);
    return Number.isFinite(start) && Number.isFinite(end)
      && start <= nowMs && end <= nowMs
      && nowMs - end <= ACTIVE_EPISODE_MS;
  });
  if (reading.is_fault === true) return { level: "fault", reason: "is_fault=true" };
  if (activeEpisodes.some((event) => event.severity === "high")) {
    return { level: "fault", reason: "active high episode" };
  }

  const value = Number(reading[layer]);
  if (Number.isFinite(value)) {
    if (layer === "gas_ratio" && value < AIR_FAULT_BELOW) {
      return { level: "fault", reason: `below ${AIR_FAULT_BELOW.toFixed(2)}` };
    }
    if (layer === "noise_idx" && value > NOISE_FAULT_ABOVE) {
      return { level: "fault", reason: `above ${NOISE_FAULT_ABOVE} dB` };
    }
  }

  if (activeEpisodes.some((event) => event.severity === "medium")) {
    return { level: "warning", reason: "active medium episode" };
  }
  if (Number.isFinite(value)) {
    if (layer === "gas_ratio" && value < AIR_WARN_BELOW) {
      return { level: "warning", reason: `below ${AIR_WARN_BELOW.toFixed(2)}` };
    }
    if (layer === "noise_idx" && value > NOISE_WARN_ABOVE) {
      return { level: "warning", reason: `above ${NOISE_WARN_ABOVE} dB` };
    }
  }
  return { level: "ok", reason: "within range" };
}

function statusForReading(reading, nowMs = referenceTime()) {
  const latestLive = state.latestLiveReadings.get(reading.node_id);
  const polledStatus = state.selectedTime === null
    ? state.nodeStatuses.get(reading.node_id)
    : null;
  const liveReceivedAtMs = state.selectedTime === null
    ? latestLive && latestLive.liveReceivedAtMs
    : undefined;
  const liveIsNewerThanStatus = Number.isFinite(liveReceivedAtMs)
    && (!polledStatus || liveReceivedAtMs > polledStatus.syncedAtMs);
  const ageMs = liveIsNewerThanStatus
    ? nowMs - liveReceivedAtMs
    : polledStatus
      ? (polledStatus.age_s * 1000) + (nowMs - polledStatus.syncedAtMs)
      : null;
  const availability = liveIsNewerThanStatus
    ? (!Number.isFinite(ageMs) || ageMs > OFFLINE_AFTER_MS
      ? "offline"
      : ageMs > NODE_IDLE_AFTER_MS ? "idle" : "live")
    : polledStatus
      ? (polledStatus.status === "offline" || ageMs > OFFLINE_AFTER_MS
        ? "offline"
        : ageMs > NODE_IDLE_AFTER_MS ? "idle" : "live")
      : undefined;
  return nodeStatus(
    {
      ...reading,
      ...(latestLive ? { liveReceivedAtMs: latestLive.liveReceivedAtMs } : {}),
      ...(availability ? { availability } : {}),
    },
    state.events,
    state.layer,
    nowMs,
  );
}

function statusLabel(level) {
  return level === "fault" ? "Fault"
    : level === "offline" ? "Offline"
      : level === "idle" ? "Idle"
        : level === "warning" ? "Warning" : level === "ok" ? "Live" : "Fault";
}

function displayLayer() {
  const noise = state.layer === "noise_idx";
  const stops = COLOR_STOPS;
  $("#legend-title").textContent = noise ? "Noise level (dB)" : "Air quality (gas ratio)";
  $("#legend-low").textContent = noise ? "25 dB · Lower = quieter" : "0.45 · Lower = worse";
  $("#legend-high").textContent = noise ? "85 dB · Higher = worse" : "1.10 · Higher = better";
  $(".legend-gradient").style.background = `linear-gradient(90deg, ${stops
    .map((stop) => `${stop.color} ${stop.at * 100}%`)
    .join(", ")})`;
  updateKpis(currentReadings());
}

function updateKpis(readings) {
  $("#kpi-nodes").textContent = String(readings.length);
  for (const [field, valueId, trendId, digits, badDirection] of [
    ["gas_ratio", "kpi-air", "kpi-air-trend", 2, -1],
    ["noise_idx", "kpi-noise", "kpi-noise-trend", 1, 1],
  ]) {
    const average = numericAverage(readings, field);
    $(`#${valueId}`).textContent = formatValue(average, digits);
    const reference = referenceTime() - 60 * 60 * 1000;
    const byNode = new Map();
    for (const item of state.readings) {
      if (!nodeSelected(item.node_id, item)) continue;
      const timestamp = Date.parse(item.ts);
      if (!Number.isFinite(timestamp) || timestamp < reference - 15 * 60 * 1000 || timestamp > reference + 15 * 60 * 1000) continue;
      const previous = byNode.get(item.node_id);
      if (!previous || Date.parse(previous.ts) < timestamp) byNode.set(item.node_id, item);
    }
    const prior = numericAverage([...byNode.values()], field);
    const trend = $(`#${trendId}`);
    trend.classList.remove("trend-good", "trend-bad");
    if (average === null || prior === null) {
      trend.textContent = "—";
      trend.title = "No reading available near one hour ago";
      trend.setAttribute("aria-label", "No reading available near one hour ago");
      continue;
    }
    const delta = average - prior;
    const direction = Math.abs(delta) < 0.005 ? "→" : delta > 0 ? "↑" : "↓";
    const bad = Math.abs(delta) >= 0.005 && Math.sign(delta) === badDirection;
    trend.textContent = direction;
    trend.classList.add(bad ? "trend-bad" : "trend-good");
    trend.title = `Change vs. about one hour ago: ${delta > 0 ? "+" : ""}${delta.toFixed(digits)}`;
    trend.setAttribute("aria-label", `${bad ? "Worse" : "Better"} than about one hour ago`);
  }
}

function updateKpiLayerEmphasis() {
  document.querySelectorAll("[data-kpi-layer]").forEach((metric) => {
    metric.classList.toggle("is-active", metric.dataset.kpiLayer === state.layer);
  });
}

function createSvgElement(tagName, attributes = {}) {
  const element = document.createElementNS("http://www.w3.org/2000/svg", tagName);
  for (const [name, value] of Object.entries(attributes)) {
    element.setAttribute(name, String(value));
  }
  return element;
}

function appendMarkerGauge(svg, centerX, centerY, radius, textY) {
  const circumference = Number((2 * Math.PI * radius).toFixed(2));
  const dashLength = Number((circumference * 0.75).toFixed(2));
  const transform = `rotate(135 ${centerX} ${centerY})`;
  const dashArray = `${dashLength} ${circumference}`;
  const circleAttributes = {
    cx: centerX,
    cy: centerY,
    r: radius,
    fill: "none",
    "stroke-dasharray": dashArray,
    transform,
  };
  svg.append(createSvgElement("circle", {
    ...circleAttributes,
    class: "marker-gauge-track",
  }));
  const arc = createSvgElement("circle", {
    ...circleAttributes,
    class: "marker-gauge-arc",
    "data-gauge-length": dashLength,
    "stroke-dashoffset": 0,
    "stroke-linecap": "round",
  });
  svg.append(arc);
  const offset = radius / Math.sqrt(2);
  svg.append(createSvgElement("path", {
    class: "marker-gauge-offline",
    d: `M ${(centerX - offset).toFixed(2)} ${(centerY + offset).toFixed(2)} A ${radius} ${radius} 0 1 1 ${(centerX + offset).toFixed(2)} ${(centerY + offset).toFixed(2)}`,
  }));
  svg.append(createSvgElement("text", {
    class: "marker-value",
    x: centerX,
    y: textY,
    "text-anchor": "middle",
    "dominant-baseline": "central",
  }));
}

function fixedPinSvg() {
  const { width, height } = MARKER_DIMENSIONS.fixed;
  const svg = createSvgElement("svg", {
    class: "marker-svg marker-svg-fixed",
    viewBox: "0 0 40 48",
    width,
    height,
    preserveAspectRatio: "xMidYMid meet",
    "aria-hidden": "true",
    focusable: "false",
  });
  svg.append(
    createSvgElement("path", {
      class: "marker-pin-shape",
      d: "M 6.39 30.78 A 18 18 0 1 1 33.61 30.78 L 21.36 44.93 Q 20 46.5 18.64 44.93 Z",
    }),
    createSvgElement("path", {
      class: "marker-pin-rim",
      d: "M 8.8 20 Q 9.5 11 16.5 7.5 M 23.5 7.5 Q 30.5 11 31.2 20",
    }),
  );
  appendMarkerGauge(svg, 20, 19, 12, 19);
  return svg;
}

function roundedKitePath(centerX, centerY, side, cornerRadius) {
  const cornerDistance = side / Math.SQRT2;
  const vertices = [
    { x: centerX, y: centerY - cornerDistance },
    { x: centerX + cornerDistance, y: centerY },
    { x: centerX, y: centerY + cornerDistance },
    { x: centerX - cornerDistance, y: centerY },
  ];
  const pointAlong = (vertex, neighbor) => {
    const length = Math.hypot(neighbor.x - vertex.x, neighbor.y - vertex.y);
    return {
      x: vertex.x + ((neighbor.x - vertex.x) / length) * cornerRadius,
      y: vertex.y + ((neighbor.y - vertex.y) / length) * cornerRadius,
    };
  };
  const formatPoint = ({ x, y }) => `${x.toFixed(2)} ${y.toFixed(2)}`;
  const commands = [];
  for (let index = 0; index < vertices.length; index += 1) {
    const vertex = vertices[index];
    const previous = vertices[(index + vertices.length - 1) % vertices.length];
    const next = vertices[(index + 1) % vertices.length];
    const incoming = pointAlong(vertex, previous);
    const outgoing = pointAlong(vertex, next);
    commands.push(
      `${index === 0 ? "M" : "L"} ${formatPoint(incoming)}`,
      `A ${cornerRadius} ${cornerRadius} 0 0 1 ${formatPoint(outgoing)}`,
    );
  }
  return `${commands.join(" ")} Z`;
}

function mobilePinSvg() {
  const { width, height } = MARKER_DIMENSIONS.mobile;
  const centerX = width / 2;
  const cornerRadius = 11;
  const shellRadius = 36 / Math.SQRT2 - cornerRadius * (Math.SQRT2 - 1);
  const centerY = height - shellRadius;
  const svg = createSvgElement("svg", {
    class: "marker-svg marker-svg-mobile",
    viewBox: `0 0 ${width} ${height}`,
    width,
    height,
    preserveAspectRatio: "xMidYMid meet",
    "aria-hidden": "true",
    focusable: "false",
  });
  svg.append(
    createSvgElement("path", {
      class: "marker-pin-shape",
      d: roundedKitePath(centerX, centerY, 36, cornerRadius),
    }),
    createSvgElement("path", {
      class: "marker-pin-rim",
      d: `M ${(centerX - 10).toFixed(2)} ${(centerY - 16).toFixed(2)} L ${(centerX - 4).toFixed(2)} ${(centerY - 21).toFixed(2)} M ${(centerX + 10).toFixed(2)} ${(centerY - 16).toFixed(2)} L ${(centerX + 4).toFixed(2)} ${(centerY - 21).toFixed(2)}`,
    }),
    createSvgElement("path", {
      class: "marker-motion-wing",
      d: `M 2 ${centerY + 8} C -1.5 ${centerY + 4} -1.5 ${centerY - 4} 2 ${centerY - 8}`,
    }),
    createSvgElement("path", {
      class: "marker-motion-wing",
      d: `M ${width - 2} ${centerY + 8} C ${width + 1.5} ${centerY + 4} ${width + 1.5} ${centerY - 4} ${width - 2} ${centerY - 8}`,
    }),
  );
  appendMarkerGauge(svg, centerX, centerY, 12, centerY);
  return svg;
}

function realPinSvg() {
  const { width, height } = MARKER_DIMENSIONS.real;
  const svg = createSvgElement("svg", {
    class: "marker-svg marker-svg-real",
    viewBox: "0 0 48 56",
    width,
    height,
    preserveAspectRatio: "xMidYMid meet",
    "aria-hidden": "true",
    focusable: "false",
  });
  svg.append(
    createSvgElement("path", {
      class: "marker-pin-shape",
      d: "M 24 2 L 39 8 L 46 22 L 43 36 L 24 56 L 5 36 L 2 22 L 9 8 Z",
    }),
    createSvgElement("path", {
      class: "marker-pin-bezel",
      d: "M 24 7.22 L 42 17.61 L 42 38.39 L 24 48.78 L 6 38.39 L 6 17.61 Z",
    }),
    createSvgElement("path", {
      class: "marker-pin-rim",
      d: "M 12 13 L 22 8 Q 24 7 26 8 L 36 13",
    }),
  );
  appendMarkerGauge(svg, 24, 28, 12, 28);
  svg.append(createSvgElement("circle", {
    class: "marker-crown",
    cx: 24,
    cy: 4,
    r: 2.6,
  }));
  return svg;
}

function markerSvgForType(type) {
  if (type === "mobile") return mobilePinSvg();
  if (type === "real") return realPinSvg();
  return fixedPinSvg();
}

function markerContent(reading) {
  const root = document.createElement("div");
  root.className = "telemetry-marker";
  const id = document.createElement("span");
  id.className = "marker-id";
  id.setAttribute("aria-hidden", "true");
  id.textContent = reading.node_id;
  root.append(id);
  updateMarkerContent(root, reading);
  return root;
}

function updateMarkerContent(content, reading, status = statusForReading(reading)) {
  const type = reading.sim === false ? "real" : reading.mode === "mobile" ? "mobile" : "fixed";
  const selected = state.activePopup && state.activePopup.nodeId === reading.node_id;
  content.className = `telemetry-marker marker-${type} status-${status.level}${selected ? " marker-selected" : ""}`;
  content.dataset.markerType = type;
  content.dataset.status = status.level;
  content.dataset.reason = status.reason;
  const label = `${reading.node_id} · ${statusLabel(status.level)} · ${state.layer === "gas_ratio" ? "Air" : "Noise"} ${formatValue(reading[state.layer], state.layer === "gas_ratio" ? 2 : 1)} (${status.reason})`;
  content.title = label;
  content.setAttribute("aria-label", label);
  let svg = content.querySelector(".marker-svg");
  if (!svg || !svg.classList.contains(`marker-svg-${type}`)) {
    const nextSvg = markerSvgForType(type);
    if (svg) svg.replaceWith(nextSvg);
    else content.insertBefore(nextSvg, content.firstChild);
    svg = nextSvg;
  }
  const value = formatValue(reading[state.layer], state.layer === "gas_ratio" ? 2 : 1);
  const valueLabel = svg.querySelector(".marker-value");
  valueLabel.textContent = value;
  valueLabel.classList.toggle("marker-value-compact", value.length >= 5);
  const anchor = HEATMAP_ANCHORS[state.layer];
  const readingValue = Number(reading[state.layer]);
  const fraction = Number.isFinite(readingValue)
    ? Math.max(0, Math.min(1, (readingValue - anchor.min) / (anchor.max - anchor.min)))
    : 0;
  const arc = svg.querySelector(".marker-gauge-arc");
  const length = Number(arc.dataset.gaugeLength);
  arc.setAttribute("stroke-dashoffset", (length * (1 - fraction)).toFixed(2));
}

function sparkline(reading) {
  const points = state.readings
    .filter((item) => item.node_id === reading.node_id && Date.parse(item.ts) >= referenceTime() - 24 * 60 * 60 * 1000)
    .sort((a, b) => Date.parse(a.ts) - Date.parse(b.ts))
    .map((item) => item[state.layer])
    .filter((value) => value !== null && value !== undefined && Number.isFinite(Number(value)))
    .map(Number);
  const width = 216;
  const height = 32;
  const min = Math.min(...points);
  const max = Math.max(...points);
  const range = max - min || 1;
  const coordinates = points.map((value, index) => {
    const x = points.length < 2 ? width / 2 : (index / (points.length - 1)) * width;
    const y = height - ((value - min) / range) * (height - 4) - 2;
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
  svg.setAttribute("role", "img");
  svg.setAttribute("aria-label", `24 hour ${state.layer === "gas_ratio" ? "air ratio" : "noise level"} trend`);
  const polyline = document.createElementNS("http://www.w3.org/2000/svg", "polyline");
  polyline.setAttribute("points", coordinates.join(" "));
  polyline.setAttribute("fill", "none");
  polyline.setAttribute("stroke", "currentColor");
  polyline.setAttribute("stroke-width", "2");
  svg.append(polyline);
  return svg;
}

function infoContent(reading, source = "reading", nodeState = statusForReading(reading)) {
  const card = document.createElement("div");
  card.className = "info-card";
  const title = document.createElement("div");
  title.className = "info-card-title";
  const heading = document.createElement("div");
  heading.className = "info-card-heading";
  const nodeLabel = document.createElement("strong");
  nodeLabel.textContent = reading.node_id;
  const status = document.createElement("span");
  status.className = `info-card-status status-${nodeState.level}`;
  status.textContent = statusLabel(nodeState.level);
  status.title = nodeState.reason;
  status.dataset.status = nodeState.level;
  status.dataset.reason = nodeState.reason;
  heading.append(nodeLabel, status);
  const closeButton = document.createElement("button");
  closeButton.type = "button";
  closeButton.className = "info-card-close";
  closeButton.setAttribute("aria-label", `Close ${reading.node_id} details`);
  closeButton.title = "Close details";
  closeButton.textContent = "×";
  closeButton.addEventListener("click", (event) => {
    event.stopPropagation();
    closeInfoWindow();
  });
  title.append(heading, closeButton);
  card.append(title);
  const grid = document.createElement("div");
  grid.className = "info-card-grid";
  const fallback = reading.location_source === "configured_fallback" || state.locationSources.get(reading.node_id) === "configured_fallback";
  const onset = source === "event" ? "Onset " : "";
  const fields = [
    [source === "event" ? "Onset air ratio" : state.layer === "gas_ratio" ? "Current air ratio" : "Air ratio", formatValue(reading.gas_ratio, 2)],
    [source === "event" ? "Onset noise" : state.layer === "noise_idx" ? "Current noise" : "Noise", `${formatValue(reading.noise_idx)} dB`],
    ["Mode", reading.mode === "mobile" ? "Mobile" : reading.mode === "fixed" ? "Fixed" : "—"],
    ["Location", fallback ? "Configured fallback (campus)" : reading.location_source === "gps" ? "Live GPS" : source === "event" ? "Event location" : "—"],
    ["Source", reading.sim ? "Simulated" : "Hardware"],
    ["Updated", formatTime(reading.ts)],
    [`${onset}Temperature`, reading.temp === null || reading.temp === undefined ? "—" : `${formatValue(reading.temp)} °C`],
    [`${onset}Humidity`, reading.rh === null || reading.rh === undefined ? "—" : `${formatValue(reading.rh)}%`],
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
  card.append(sparkline(reading));
  const eventsLink = document.createElement("button");
  eventsLink.type = "button";
  eventsLink.className = "info-events-link";
  eventsLink.textContent = "View events";
  eventsLink.addEventListener("click", () => {
    setEventsOpen(true);
    document.querySelectorAll(".event-filter").forEach((button) => {
      button.setAttribute("aria-pressed", String(button.dataset.eventFilter === "all"));
      button.classList.toggle("is-selected", button.dataset.eventFilter === "all");
    });
    state.eventFilter = "all";
    renderLog();
  });
  card.append(eventsLink);
  return card;
}

function hasMapPosition(reading) {
  if (
    reading.lat === null || reading.lat === undefined || reading.lat === ""
    || reading.lon === null || reading.lon === undefined || reading.lon === ""
  ) return false;
  const lat = Number(reading.lat);
  const lng = Number(reading.lon);
  const coordinatesValid = Number.isFinite(lat) && Number.isFinite(lng)
    && lat >= -90 && lat <= 90 && lng >= -180 && lng <= 180;
  const positionValid = reading.fix !== false && reading.fix !== 0;
  return coordinatesValid && (
    positionValid || reading.location_source === "configured_fallback"
  );
}

function coordinateDistanceMeters(first, second) {
  const radius = 6371000;
  const firstLat = first.lat * Math.PI / 180;
  const secondLat = second.lat * Math.PI / 180;
  const deltaLat = (second.lat - first.lat) * Math.PI / 180;
  const deltaLng = (second.lng - first.lng) * Math.PI / 180;
  const haversine = Math.sin(deltaLat / 2) ** 2
    + Math.cos(firstLat) * Math.cos(secondLat) * Math.sin(deltaLng / 2) ** 2;
  return 2 * radius * Math.asin(Math.sqrt(haversine));
}

function markerPosition(marker) {
  const position = marker.position;
  if (!position) return null;
  const lat = typeof position.lat === "function" ? position.lat() : position.lat;
  const lng = typeof position.lng === "function" ? position.lng() : position.lng;
  return Number.isFinite(Number(lat)) && Number.isFinite(Number(lng))
    ? { lat: Number(lat), lng: Number(lng) }
    : null;
}

function cancelMarkerAnimation(nodeId) {
  const animation = state.markerAnimations.get(nodeId);
  if (animation) {
    window.cancelAnimationFrame(animation.frame);
    state.markerAnimations.delete(nodeId);
  }
}

function animateMarker(marker, nodeId, target) {
  cancelMarkerAnimation(nodeId);
  const start = markerPosition(marker);
  if (!start || coordinateDistanceMeters(start, target) > 50) {
    marker.position = target;
    return;
  }
  const startedAt = performance.now();
  const animation = { frame: null };
  state.markerAnimations.set(nodeId, animation);
  const draw = (timestamp) => {
    if (state.markerAnimations.get(nodeId) !== animation) return;
    const progress = Math.min(1, (timestamp - startedAt) / 4800);
    marker.position = {
      lat: start.lat + (target.lat - start.lat) * progress,
      lng: start.lng + (target.lng - start.lng) * progress,
    };
    if (progress === 1) {
      state.markerAnimations.delete(nodeId);
    } else {
      animation.frame = window.requestAnimationFrame(draw);
    }
  };
  animation.frame = window.requestAnimationFrame(draw);
}

function fitInitialMapBounds(readings) {
  if (
    !state.map
    || !state.historyLoaded
    || state.initialBoundsFitted
    || state.initialBoundsFitScheduled
  ) return;
  const points = readings.filter(hasMapPosition);
  if (!points.length) return;
  const bounds = new google.maps.LatLngBounds();
  for (const reading of points) {
    bounds.extend({ lat: Number(reading.lat), lng: Number(reading.lon) });
  }
  state.initialBoundsFitScheduled = true;
  state.mapInteractionActive = true;
  let firstFrame = null;
  firstFrame = window.requestAnimationFrame(() => {
    state.initialBoundsFrames.delete(firstFrame);
    let secondFrame = null;
    secondFrame = window.requestAnimationFrame(() => {
      state.initialBoundsFrames.delete(secondFrame);
      if (!state.map || state.initialBoundsFitted) {
        state.initialBoundsFitScheduled = false;
        return;
      }
      const map = state.map;
      state.mapInteractionActive = true;
      map.setOptions({ maxZoom: INITIAL_FIT_MAX_ZOOM });
      google.maps.event.addListenerOnce(map, "idle", () => {
        if (state.map !== map) return;
        if (map.getZoom() > INITIAL_FIT_MAX_ZOOM) map.setZoom(INITIAL_FIT_MAX_ZOOM);
        map.setOptions({ maxZoom: undefined });
      });
      map.fitBounds(bounds, { top: 56, right: 56, bottom: 108, left: 56 });
      state.initialBoundsFitted = true;
      state.initialBoundsFitScheduled = false;
    });
    state.initialBoundsFrames.add(secondFrame);
  });
  state.initialBoundsFrames.add(firstFrame);
}

function createInfoWindow() {
  const infoWindow = new state.InfoWindow({
    maxWidth: 280,
    headerDisabled: true,
    pixelOffset: new google.maps.Size(0, -8),
  });
  state.mapListeners.push(infoWindow.addListener("closeclick", () => {
    clearActivePopup();
  }));
  return infoWindow;
}

function setMarkerSelected(nodeId, selected) {
  const marker = state.markers.get(nodeId);
  if (!marker) return;
  marker.content.classList.toggle("marker-selected", selected);
  marker.zIndex = selected || marker.content.matches(":hover") ? 1000 : 1;
}

function clearActivePopup() {
  if (state.activePopup) setMarkerSelected(state.activePopup.nodeId, false);
  state.activePopup = null;
}

function closeInfoWindow() {
  if (state.infoWindow) state.infoWindow.close();
  clearActivePopup();
}

function openInfoWindow(reading, marker = state.markers.get(reading.node_id), source = "reading") {
  if (!marker || !state.infoWindow) return;
  if (state.activePopup && state.activePopup.nodeId !== reading.node_id) {
    setMarkerSelected(state.activePopup.nodeId, false);
  }
  state.activePopup = { nodeId: reading.node_id, reading, source };
  setMarkerSelected(reading.node_id, true);
  state.infoWindow.setContent(infoContent(reading, source));
  state.infoWindow.open({ map: state.map, anchor: marker });
}

function renderNodePresentation(reading, nowMs = referenceTime()) {
  const status = statusForReading(reading, nowMs);
  const marker = state.markers.get(reading.node_id);
  if (marker) {
    updateMarkerContent(marker.content, reading, status);
    marker.title = marker.content.title;
  }
  if (
    state.activePopup
    && state.activePopup.nodeId === reading.node_id
    && state.activePopup.source === "reading"
    && state.infoWindow
  ) {
    state.activePopup.reading = reading;
    state.infoWindow.setContent(infoContent(reading, "reading", status));
  }
}

function removeMarkerListener(nodeId) {
  const listener = state.markerListeners.get(nodeId);
  if (listener) listener.marker.removeEventListener("gmp-click", listener.handler);
  state.markerListeners.delete(nodeId);
}

function addMarkerClickListener(nodeId, marker, callback) {
  const handler = () => callback();
  marker.addEventListener("gmp-click", handler);
  state.markerListeners.set(nodeId, { marker, handler });
}

function addMarkerPresentationListeners(marker, nodeId) {
  const setEmphasis = (emphasized) => {
    const selected = state.activePopup && state.activePopup.nodeId === nodeId;
    marker.zIndex = emphasized || selected ? 1000 : 1;
  };
  marker.content.addEventListener("pointerenter", () => setEmphasis(true));
  marker.content.addEventListener("pointerleave", () => setEmphasis(false));
  marker.content.addEventListener("focusin", () => setEmphasis(true));
  marker.content.addEventListener("focusout", () => setEmphasis(false));
}

function updateMarkers(readings, animateMobile = false) {
  const positions = spreadMarkerPositions(readings);
  const visible = new Set();
  for (const reading of readings) {
    if (!hasMapPosition(reading)) continue;
    visible.add(reading.node_id);
    const position = positions.get(reading.node_id);
    let marker = state.markers.get(reading.node_id);
    if (!marker) {
      marker = new state.AdvancedMarkerElement({
        map: state.map,
        position,
        title: reading.node_id,
        content: markerContent(reading),
        gmpClickable: true,
      });
      marker.zIndex = state.activePopup && state.activePopup.nodeId === reading.node_id ? 1000 : 1;
      addMarkerPresentationListeners(marker, reading.node_id);
      addMarkerClickListener(reading.node_id, marker, () => {
        const latest = currentReadings().find((item) => item.node_id === reading.node_id) || reading;
        openInfoWindow(latest, marker);
      });
      state.markers.set(reading.node_id, marker);
      state.markerTargets.set(reading.node_id, position);
      renderNodePresentation(reading);
    } else {
      const previousTarget = state.markerTargets.get(reading.node_id);
      const targetChanged = !previousTarget
        || coordinateDistanceMeters(previousTarget, position) > 0.1;
      if (animateMobile && state.selectedTime === null && reading.mode === "mobile") {
        if (targetChanged) animateMarker(marker, reading.node_id, position);
      } else if (
        state.selectedTime !== null
        || targetChanged
        || !state.markerAnimations.has(reading.node_id)
      ) {
        cancelMarkerAnimation(reading.node_id);
        marker.position = position;
      }
      state.markerTargets.set(reading.node_id, position);
      renderNodePresentation(reading);
      const selected = state.activePopup && state.activePopup.nodeId === reading.node_id;
      marker.zIndex = selected || marker.content.matches(":hover") ? 1000 : 1;
    }
    marker.title = marker.content.title;
  }
  for (const [nodeId, marker] of state.markers) {
    if (!visible.has(nodeId)) {
      if (state.activePopup && state.activePopup.nodeId === nodeId) closeInfoWindow();
      cancelMarkerAnimation(nodeId);
      state.markerTargets.delete(nodeId);
      removeMarkerListener(nodeId);
      marker.map = null;
      state.markers.delete(nodeId);
    } else {
      marker.map = state.map;
    }
  }
  if (visible.size) markStartup("markers-drawn");
}

function spreadMarkerPositions(readings) {
  const positioned = readings
    .filter(hasMapPosition)
    .slice()
    .sort((a, b) => a.node_id.localeCompare(b.node_id));
  const positions = new Map();
  const projection = state.map && state.map.getProjection();
  const zoom = state.map && Number.isFinite(state.map.getZoom()) ? state.map.getZoom() : 14;
  const scale = 2 ** zoom;
  if (!projection || !projection.fromLatLngToPoint || !projection.fromPointToLatLng) {
    for (const reading of positioned) {
      positions.set(reading.node_id, { lat: Number(reading.lat), lng: Number(reading.lon) });
    }
    return positions;
  }

  const placed = [];
  const overlaps = (point, dimensions, other) => {
    const left = point.x - dimensions.width / 2;
    const right = point.x + dimensions.width / 2;
    const top = point.y - dimensions.height;
    const bottom = point.y;
    const otherLeft = other.point.x - other.dimensions.width / 2;
    const otherRight = other.point.x + other.dimensions.width / 2;
    const otherTop = other.point.y - other.dimensions.height;
    const otherBottom = other.point.y;
    return left < otherRight && right > otherLeft && top < otherBottom && bottom > otherTop;
  };

  positioned.forEach((reading, index) => {
    const original = projection.fromLatLngToPoint({
      lat: Number(reading.lat),
      lng: Number(reading.lon),
    });
    const dimensions = reading.sim === false
      ? MARKER_DIMENSIONS.real
      : reading.mode === "mobile" ? MARKER_DIMENSIONS.mobile : MARKER_DIMENSIONS.fixed;
    const point = { x: original.x * scale, y: original.y * scale };
    let separated = point;
    if (placed.some((other) => overlaps(point, dimensions, other))) {
      let found = false;
      for (let radius = 4; radius <= 200 && !found; radius += 4) {
        for (let direction = 0; direction < 16; direction += 1) {
          const angle = (2 * Math.PI * direction) / 16 + (index % 16) * 0.03;
          const candidate = {
            x: point.x + Math.cos(angle) * radius,
            y: point.y + Math.sin(angle) * radius,
          };
          if (!placed.some((other) => overlaps(candidate, dimensions, other))) {
            separated = candidate;
            found = true;
            break;
          }
        }
      }
    }
    const latLng = projection.fromPointToLatLng(new google.maps.Point(
      separated.x / scale,
      separated.y / scale,
    ));
    positions.set(reading.node_id, { lat: latLng.lat(), lng: latLng.lng() });
    placed.push({ point: separated, dimensions });
  });
  return positions;
}

function removeTrails() {
  for (const trail of state.trails) trail.setMap(null);
  state.trails = [];
}

function updateTrails() {
  if (!SHOW_NODE_TRAILS) {
    if (state.trails.length) removeTrails();
    return;
  }
  removeTrails();
  const tracks = new Map();
  const cutoff = referenceTime() - TRAIL_WINDOW_MS;
  for (const reading of state.readings) {
    if (
      !nodeSelected(reading.node_id, reading)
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
    if (ts < cutoff || ts > referenceTime()) continue;
    const value = Number(reading[state.layer]);
    if (!tracks.has(reading.node_id)) tracks.set(reading.node_id, []);
    tracks.get(reading.node_id).push({ lat, lng, ts, value });
  }
  for (const points of tracks.values()) {
    points.sort((a, b) => a.ts - b.ts);
    const sampled = [];
    for (const point of points) {
      if (!sampled.length || point.ts - sampled[sampled.length - 1].ts >= TRAIL_SAMPLE_INTERVAL_MS) {
        sampled.push(point);
      }
    }
    if (points.length > 1 && sampled[sampled.length - 1] !== points[points.length - 1]) {
      sampled.push(points[points.length - 1]);
    }
    for (let index = 1; index < sampled.length; index += 1) {
      const previous = sampled[index - 1];
      const current = sampled[index];
      if (current.ts - previous.ts > 5 * 60 * 1000) continue;
      const value = (previous.value + current.value) / 2;
      if (!Number.isFinite(value)) continue;
      const segment = new google.maps.Polyline({
        map: state.map,
        path: [{ lat: previous.lat, lng: previous.lng }, { lat: current.lat, lng: current.lng }],
        strokeColor: channelColor(value),
        strokeOpacity: 0.55,
        strokeWeight: 3,
        clickable: false,
      });
      state.trails.push(segment);
    }
  }
}

function channelColor(value) {
  const anchors = HEATMAP_ANCHORS[state.layer];
  const normalized = Math.max(0, Math.min(1, (value - anchors.min) / (anchors.max - anchors.min)));
  const stops = COLOR_STOPS;
  for (let index = 1; index < stops.length; index += 1) {
    if (normalized > stops[index].at) continue;
    const start = stops[index - 1];
    const end = stops[index];
    const fraction = (normalized - start.at) / Math.max(end.at - start.at, 0.0001);
    const channels = [1, 3, 5].map((offset) => {
      const from = parseInt(start.color.slice(offset, offset + 2), 16);
      const to = parseInt(end.color.slice(offset, offset + 2), 16);
      return Math.round(from + (to - from) * fraction).toString(16).padStart(2, "0");
    });
    return `#${channels.join("")}`;
  }
  return stops[stops.length - 1].color;
}

function installHeatmapOverlay() {
  if (!state.map || !google.maps.OverlayView) return;
  const overlay = new google.maps.OverlayView();
  let canvas = null;
  let drawTimer = null;
  let lastDrawAt = 0;
  overlay.onAdd = () => {
    canvas = document.createElement("canvas");
    canvas.className = "heatmap-canvas";
    canvas.setAttribute("aria-hidden", "true");
    canvas.style.position = "absolute";
    canvas.style.pointerEvents = "none";
    canvas.style.filter = "blur(10px)";
    overlay.getPanes().overlayLayer.append(canvas);
  };
  overlay.draw = () => {
    if (!canvas || drawTimer !== null) return;
    const delay = Math.max(0, 100 - (performance.now() - lastDrawAt));
    drawTimer = window.setTimeout(() => {
      drawTimer = null;
      if (!canvas) return;
      drawHeatmapCanvas(overlay, canvas, currentReadings());
      lastDrawAt = performance.now();
    }, delay);
  };
  overlay.onRemove = () => {
    if (drawTimer !== null) window.clearTimeout(drawTimer);
    drawTimer = null;
    if (canvas) canvas.remove();
    canvas = null;
  };
  overlay.setMap(state.map);
  state.heatmapOverlay = overlay;
}

function drawHeatmapCanvas(overlay, canvas, readings) {
  const drawId = state.heatmapDrawCount;
  state.heatmapDrawCount += 1;
  const drawStart = `anm:heatmap-canvas-start:${drawId}`;
  const drawEnd = `anm:heatmap-canvas-end:${drawId}`;
  performance.mark(drawStart);
  const width = Math.max(1, $("#map").clientWidth);
  const height = Math.max(1, $("#map").clientHeight);
  const scale = 0.5;
  const drawWidth = Math.max(1, Math.ceil(width * scale));
  const drawHeight = Math.max(1, Math.ceil(height * scale));
  if (canvas.width !== drawWidth || canvas.height !== drawHeight) {
    canvas.width = drawWidth;
    canvas.height = drawHeight;
  }
  canvas.style.width = `${width}px`;
  canvas.style.height = `${height}px`;
  canvas.style.left = `${-width / 2}px`;
  canvas.style.top = `${-height / 2}px`;
  const context = canvas.getContext("2d");
  context.clearRect(0, 0, drawWidth, drawHeight);
  const samples = readings
    .filter((reading) => hasMapPosition(reading) && reading[state.layer] !== null && reading[state.layer] !== undefined)
    .map((reading) => ({
      lat: Number(reading.lat),
      lng: Number(reading.lon),
      value: Number(reading[state.layer]),
    }))
    .filter((item) => Number.isFinite(item.lat) && Number.isFinite(item.lng) && Number.isFinite(item.value));
  if (samples.length) {
    const projection = overlay.getProjection();
    const zoom = state.map.getZoom() || 13;
    const points = samples.map((sample) => {
      const pixel = projection.fromLatLngToDivPixel(new google.maps.LatLng(sample.lat, sample.lng));
      return {
        x: (pixel.x + width / 2) * scale,
        y: (pixel.y + height / 2) * scale,
        value: state.layer === "noise_idx" ? 10 ** (sample.value / 10) : sample.value,
        metersPerPixel: 156543.03392 * Math.cos(sample.lat * Math.PI / 180) / (2 ** zoom) / scale,
        lat: sample.lat,
      };
    });
    if (!state.heatmapBuffer) state.heatmapBuffer = document.createElement("canvas");
    const offscreen = state.heatmapBuffer;
    if (offscreen.width !== drawWidth || offscreen.height !== drawHeight) {
      offscreen.width = drawWidth;
      offscreen.height = drawHeight;
    }
    const draw = offscreen.getContext("2d");
    draw.clearRect(0, 0, drawWidth, drawHeight);
    const step = 10;
    for (let y = -step; y < drawHeight + step; y += step) {
      for (let x = -step; x < drawWidth + step; x += step) {
        let weighted = 0;
        let totalWeight = 0;
        let nearest = Infinity;
        for (const point of points) {
          const distance = Math.hypot(point.x - x, point.y - y);
          const meters = distance * point.metersPerPixel;
          if (meters > 650) continue;
          nearest = Math.min(nearest, meters);
          const weight = 1 / Math.max(meters * meters, 1);
          weighted += point.value * weight;
          totalWeight += weight;
        }
        if (!totalWeight) continue;
        const combined = weighted / totalWeight;
        const value = state.layer === "noise_idx" ? 10 * Math.log10(combined) : combined;
        draw.globalAlpha = Math.max(0, Math.min(1, (650 - nearest) / 180));
        draw.fillStyle = channelColor(value);
        draw.fillRect(x, y, step + 1, step + 1);
      }
    }
    context.save();
    context.globalAlpha = state.heatmapOpacity === null
      ? HEATMAP_ALPHA[state.resolvedTheme]
      : state.heatmapOpacity;
    context.drawImage(offscreen, 0, 0);
    context.restore();
  }
  canvas.style.opacity = "0.72";
  canvas.style.transition = "opacity 180ms ease";
  requestAnimationFrame(() => { canvas.style.opacity = "1"; });
  performance.mark(drawEnd);
  performance.measure(`anm:local:heatmap-canvas:${drawId}`, drawStart, drawEnd);
  state.heatmapReady = true;
  markStartup("heatmap-drawn");
  revealMapContent();
}

function scheduleSurfaceUpdate() {
  const timedOut = state.mapRevealTimedOut;
  if (
    !state.mapRevealRequested
    || (!state.firstMapIdle && !timedOut)
    || (state.mapInteractionActive && !timedOut)
  ) {
    return;
  }
  if (state.surfaceRenderFrame !== null) return;
  state.surfaceRenderFrame = window.requestAnimationFrame(() => {
    state.surfaceRenderFrame = null;
    const revealTimedOut = state.mapRevealTimedOut;
    if (
      !state.mapRevealRequested
      || (!state.firstMapIdle && !revealTimedOut)
      || (state.mapInteractionActive && !revealTimedOut)
      || !state.map
    ) {
      return;
    }
    if (state.heatmapOverlay) state.heatmapOverlay.draw();
  });
}

function renderMapData(animateMobile = false) {
  const readings = currentReadings();
  if (!state.map || !state.AdvancedMarkerElement || !state.mapRevealRequested) {
    updateKpis(readings);
    displayLayer();
    return;
  }
  if (state.mapInitialPaintPending) {
    updateKpis(readings);
    displayLayer();
    return;
  }
  updateMarkers(readings, animateMobile);
  fitInitialMapBounds(readings);
  updateTrails();
  scheduleSurfaceUpdate();
  updateKpis(readings);
  displayLayer();
  renderLog();
}

function eventTime(event) {
  return event.start_ts || event.ts || event.end_ts;
}

function updateAlertBadge(readings, visibleEpisodes, reference) {
  let faultCount = 0;
  let warningCount = 0;
  for (const reading of readings) {
    const level = statusForReading(reading, reference).level;
    if (level === "fault") faultCount += 1;
    else if (level === "warning") warningCount += 1;
  }
  const activeCount = faultCount + warningCount;
  $("#header-event-count").textContent = String(activeCount);
  $("#header-event-count").classList.toggle("has-active", activeCount > 0);
  const alertLabel = activeCount === 1 ? "active alert" : "active alerts";
  const alertSummary = `${activeCount} ${alertLabel} (${faultCount} fault, ${warningCount} warning) · ${visibleEpisodes.length} events in 24 h`;
  $("#events-toggle").title = alertSummary;
  $("#events-toggle").setAttribute("aria-label", alertSummary);
  $("#event-count").textContent = `${visibleEpisodes.length} total (24 h)`;
}

function refreshNodeStatuses() {
  const reference = referenceTime();
  const readings = currentReadings();
  for (const reading of readings) {
    renderNodePresentation(reading, reference);
  }
  const visibleEpisodes = state.events.filter((event) => (
    nodeSelected(event.node_id, event)
    && Date.parse(event.start_ts || eventTime(event)) <= reference
  ));
  updateAlertBadge(readings, visibleEpisodes, reference);
}

function renderLog() {
  const list = $("#log-list");
  const previousScrollTop = list.scrollTop;
  const reference = referenceTime();
  const visibleEpisodes = state.events.filter((event) => (
    nodeSelected(event.node_id, event) && Date.parse(event.start_ts || eventTime(event)) <= reference
  ));
  updateAlertBadge(currentReadings(), visibleEpisodes, reference);
  const events = [...state.events]
    .filter((event) => Date.parse(event.start_ts || eventTime(event)) <= reference)
    .filter((event) => nodeSelected(event.node_id, event))
    .filter((event) => state.eventFilter === "all"
      || (state.eventFilter === "faults"
        ? event.severity === "high" || event.is_fault
        : event.severity !== "high" && !event.is_fault))
    .sort((a, b) => Date.parse(eventTime(b)) - Date.parse(eventTime(a)));
  list.replaceChildren();
  if (!events.length) {
    const empty = document.createElement("div");
    empty.className = "empty-log";
    empty.textContent = "No events in this range";
    list.append(empty);
    list.scrollTop = previousScrollTop;
    renderTimelineLanes();
    return;
  }
  const groups = new Map();
  for (const event of events) {
    const key = `${event.node_id}\u0000${event.event_label || "Environmental alert"}`;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(event);
  }
  for (const group of [...groups.values()].slice(0, 100)) {
    const first = group[0];
    const details = document.createElement("details");
    details.className = `event-group severity-${first.severity || "info"}`;
    const summary = document.createElement("summary");
    const meta = document.createElement("span");
    meta.className = "event-meta";
    const time = document.createElement("time");
    time.textContent = relativeTime(eventTime(first));
    time.title = BAKU_REPLAY_TIME.format(new Date(eventTime(first)));
    const badge = document.createElement("span");
    badge.className = "event-type";
    badge.textContent = first.severity === "high" ? "FAULT" : "EVENT";
    meta.append(time, badge);
    const title = document.createElement("span");
    title.className = "event-title";
    title.textContent = `${first.event_label || "Environmental alert"} · ${first.node_id}${group.length > 1 ? ` ×${group.length}` : ""}`;
    summary.append(meta, title);
    summary.addEventListener("click", () => focusEvent(first));
    details.append(summary);
    for (const event of group) {
      const row = document.createElement("button");
      row.type = "button";
      row.className = "log-item event-episode";
      row.setAttribute("aria-label", `View ${event.event_label || "event"} from ${event.node_id} at ${formatTime(eventTime(event))}`);
      const onset = document.createElement("span");
      onset.className = "event-onset";
      onset.textContent = `${formatTime(eventTime(event))} · Air ${formatValue(event.gas_ratio, 2)} · Noise ${formatValue(event.noise_idx)} dB · Temp ${formatValue(event.temp)} °C · RH ${formatValue(event.rh)}%`;
      const simulated = document.createElement("span");
      simulated.className = "sim-badge";
      simulated.textContent = event.sim ? "Simulated" : "Hardware";
      row.append(onset, simulated);
      row.addEventListener("click", () => focusEvent(event));
      details.append(row);
    }
    list.append(details);
  }
  list.style.contentVisibility = events.length > 30 ? "auto" : "visible";
  list.scrollTop = previousScrollTop;
  renderTimelineLanes();
}

function renderTimelineLanes() {
  renderEventLane();
  renderDataCoverage();
}

function renderEventLane() {
  const lane = $("#event-lane");
  if (!lane || !state.eventLaneDirty) return;
  state.eventLaneDirty = false;
  lane.replaceChildren();
  if (!Number.isFinite(state.historyStart) || !Number.isFinite(state.historyEnd)) return;

  const buckets = Array.from({ length: TIMELINE_BUCKET_COUNT }, () => []);
  const selectedNodes = new Map();
  for (const event of state.events) {
    const timestamp = Date.parse(event.start_ts || eventTime(event));
    if (!selectedNodes.has(event.node_id)) {
      selectedNodes.set(event.node_id, nodeSelected(event.node_id, event));
    }
    if (
      !selectedNodes.get(event.node_id)
      || !Number.isFinite(timestamp)
      || timestamp < state.historyStart
      || timestamp > state.historyEnd
    ) continue;
    const index = Math.min(
      TIMELINE_BUCKET_COUNT - 1,
      Math.floor((timestamp - state.historyStart) / TIMELINE_BUCKET_MS),
    );
    buckets[index].push(event);
  }

  const maxCount = Math.max(1, ...buckets.map((events) => events.length));
  const laneHeight = lane.clientHeight || 14;
  for (const [index, events] of buckets.entries()) {
    if (!events.length) continue;
    const start = state.historyStart + index * TIMELINE_BUCKET_MS;
    const end = Math.min(state.historyEnd, start + TIMELINE_BUCKET_MS);
    const severity = events.some((event) => event.severity === "high")
      ? "high"
      : events.some((event) => event.severity === "medium") ? "medium" : "low";
    const bucket = { start, end, severity, events };
    const timeRange = `${BAKU_CLOCK_TIME.format(new Date(start))}–${BAKU_CLOCK_TIME.format(new Date(end))} GMT+4`;
    const episodeWord = events.length === 1 ? "episode" : "episodes";
    const button = document.createElement("button");
    button.type = "button";
    button.className = `event-bucket severity-${severity}`;
    button.style.gridColumn = `${index + 1} / span 1`;
    button.style.height = `${laneHeight * Math.max(0.28, Math.sqrt(events.length / maxCount))}px`;
    button.dataset.bucketIndex = String(index);
    button.dataset.count = String(events.length);
    button.dataset.worstSeverity = severity;
    button.setAttribute(
      "aria-label",
      `${timeRange}, ${events.length} ${episodeWord}, worst severity ${severity}`,
    );
    button.addEventListener("mouseenter", () => showEventBucketTooltip(bucket, button));
    button.addEventListener("mouseleave", () => {
      if (document.activeElement !== button) hideTimelineTooltip();
    });
    button.addEventListener("focus", () => showEventBucketTooltip(bucket, button));
    button.addEventListener("blur", () => {
      if (!lane.contains(document.activeElement)) hideTimelineTooltip();
    });
    button.addEventListener("click", () => selectReplayBucket(bucket));
    button.addEventListener("keydown", (event) => {
      if (event.key === "Escape") {
        hideTimelineTooltip();
        return;
      }
      if (event.key !== "ArrowLeft" && event.key !== "ArrowRight") return;
      const buttons = [...lane.querySelectorAll(".event-bucket")];
      const currentIndex = buttons.indexOf(button);
      const step = event.key === "ArrowRight" ? 1 : -1;
      const next = buttons[currentIndex + step];
      if (!next) return;
      event.preventDefault();
      next.focus({ preventScroll: true });
    });
    lane.append(button);
  }
}

function renderDataCoverage() {
  const track = $("#timeline-coverage");
  if (!track || !state.coverageDirty) return;
  state.coverageDirty = false;
  const coverage = Array(TIMELINE_BUCKET_COUNT).fill(false);
  const span = state.historyEnd - state.historyStart;
  if (Number.isFinite(state.historyStart) && Number.isFinite(state.historyEnd) && span > 0) {
    const selectedNodeIds = new Set(currentReadings().map((reading) => reading.node_id));
    const markReading = (reading, isLive = false) => {
      if (!selectedNodeIds.has(reading.node_id)) return;
      const timestamp = Date.parse(reading.ts);
      if (!Number.isFinite(timestamp) || timestamp < state.historyStart) return;
      let index;
      if (timestamp > state.historyEnd) {
        if (!isLive || Date.now() - (reading.liveReceivedAtMs || 0) > OFFLINE_AFTER_MS) return;
        index = TIMELINE_BUCKET_COUNT - 1;
      } else {
        index = Math.min(
          TIMELINE_BUCKET_COUNT - 1,
          Math.floor((timestamp - state.historyStart) / TIMELINE_BUCKET_MS),
        );
      }
      coverage[index] = true;
    };
    state.readings.forEach(markReading);
    state.latestLiveReadings.forEach((reading) => markReading(reading, true));
  }
  state.timelineCoverage = coverage;
  track.replaceChildren();
  const fragment = document.createDocumentFragment();
  coverage.forEach((hasData, index) => {
    const segment = document.createElement("span");
    segment.className = `coverage-bucket ${hasData ? "has-data" : "no-data"}`;
    segment.style.gridColumn = `${index + 1} / span 1`;
    fragment.append(segment);
  });
  track.append(fragment);
}

function showEventBucketTooltip(bucket, anchor) {
  const counts = new Map();
  for (const event of bucket.events) {
    const label = event.event_label || "Environmental alert";
    counts.set(label, (counts.get(label) || 0) + 1);
  }
  const sortedLabels = [...counts.entries()]
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
  const labels = sortedLabels
    .slice(0, 3)
    .map(([label, count]) => `${label} x${count}`)
    .join(", ");
  const otherCount = sortedLabels.slice(3).reduce((total, [, count]) => total + count, 0);
  const labelSummary = `${labels}${otherCount ? `, +${otherCount} other` : ""}`;
  const nodes = [...new Set(bucket.events.map((event) => event.node_id))].sort().join(", ");
  const range = `${BAKU_CLOCK_TIME.format(new Date(bucket.start))}–${BAKU_CLOCK_TIME.format(new Date(bucket.end))} GMT+4`;
  const tooltip = $("#timeline-tooltip");
  tooltip.textContent = `${range} · ${bucket.events.length} ${bucket.events.length === 1 ? "episode" : "episodes"} · worst ${bucket.severity}\n${labelSummary}\nNodes: ${nodes}`;
  tooltip.classList.add("is-visible");
  const bounds = anchor.getBoundingClientRect();
  positionTimelineTooltip(bounds.left + bounds.width / 2);
}

function hideTimelineTooltip() {
  $("#timeline-tooltip").classList.remove("is-visible");
}

function showTimelineTimeTooltip(time, anchorX = null) {
  const span = state.historyEnd - state.historyStart;
  const bucket = Number.isFinite(span) && span > 0
    ? Math.min(TIMELINE_BUCKET_COUNT - 1, Math.floor((time - state.historyStart) / TIMELINE_BUCKET_MS))
    : -1;
  const hasData = bucket >= 0 && state.timelineCoverage[bucket];
  const tooltip = $("#timeline-tooltip");
  tooltip.textContent = `${BAKU_REPLAY_TIME.format(new Date(time))}${hasData ? "" : " · No data"}`;
  tooltip.classList.add("is-visible");
  if (!Number.isFinite(anchorX)) {
    const slider = $("#history-slider");
    const bounds = slider.getBoundingClientRect();
    const fraction = Math.max(0, Math.min(1, Number(slider.value) / Number(slider.max)));
    anchorX = bounds.left + bounds.width * fraction;
  }
  positionTimelineTooltip(anchorX);
}

function positionTimelineTooltip(anchorX) {
  const tooltip = $("#timeline-tooltip");
  tooltip.style.left = "";
  tooltip.style.right = "";
  const parent = tooltip.offsetParent;
  const parentBounds = parent.getBoundingClientRect();
  const tooltipWidth = tooltip.getBoundingClientRect().width;
  const padding = 8;
  const parentLeft = parentBounds.left + parent.clientLeft;
  const maxLeft = Math.max(padding, parent.clientWidth - tooltipWidth - padding);
  const desiredLeft = anchorX - parentLeft - tooltipWidth / 2;
  tooltip.style.left = `${Math.max(padding, Math.min(maxLeft, desiredLeft))}px`;
}

function timelineTimeAtClientX(clientX) {
  if (!Number.isFinite(state.historyStart) || !Number.isFinite(state.historyEnd)) return null;
  const track = $(".timeline-track");
  const bounds = track.getBoundingClientRect();
  const usableWidth = Math.max(1, bounds.width - 2 * TIMELINE_THUMB_INSET_PX);
  const fraction = Math.max(
    0,
    Math.min(1, (clientX - bounds.left - TIMELINE_THUMB_INSET_PX) / usableWidth),
  );
  return state.historyStart + fraction * (state.historyEnd - state.historyStart);
}

function selectReplayBucket(bucket) {
  const slider = $("#history-slider");
  const time = bucket.start + (bucket.end - bucket.start) / 2;
  const span = state.historyEnd - state.historyStart;
  if (!Number.isFinite(span) || span <= 0) return;
  stopPlayback();
  slider.value = String(((time - state.historyStart) / span) * Number(slider.max));
  setSelectedTime(time);
}

function focusEvent(event) {
  if (!state.map) return;
  const current = currentReadings().find((item) => item.node_id === event.node_id);
  const marker = state.markers.get(event.node_id);
  const eventLat = Number(event.lat);
  const eventLng = Number(event.lon);
  const location = marker ? markerPosition(marker)
    : Number.isFinite(eventLat) && Number.isFinite(eventLng) ? { lat: eventLat, lng: eventLng }
      : current && hasMapPosition(current) ? { lat: Number(current.lat), lng: Number(current.lon) } : null;
  if (!location) {
    showError(`No GPS position is available for ${event.node_id}.`);
    window.setTimeout(hideError, 3500);
    return;
  }
  state.map.panTo(location);
  state.map.setZoom(Math.max(state.map.getZoom() || 13, 16));
  let selectedMarker = marker;
  if (!selectedMarker && Number.isFinite(location.lat) && Number.isFinite(location.lng)) {
    selectedMarker = new state.AdvancedMarkerElement({
      map: state.map,
      position: location,
      title: event.node_id,
      content: markerContent({ ...event, mode: "fixed" }),
      gmpClickable: true,
    });
    state.markers.set(event.node_id, selectedMarker);
    state.markerTargets.set(event.node_id, location);
    addMarkerClickListener(event.node_id, selectedMarker, () => openInfoWindow(event, selectedMarker, "event"));
  }
  if (selectedMarker) {
    openInfoWindow({
      ...event,
      ts: eventTime(event),
      mode: current && current.mode,
      location_source: current && current.location_source,
    }, selectedMarker, "event");
  }
}

function mergeReading(reading) {
  if (!reading || typeof reading !== "object" || !reading.node_id || !reading.ts) return;
  if (reading.location_source) {
    state.locationSources.set(reading.node_id, reading.location_source);
  }
  const timestamp = Date.parse(reading.ts);
  if (!Number.isFinite(timestamp)) return;
  const bucket = Math.floor(timestamp / 60000) * 60000;
  const bucketTime = new Date(bucket).toISOString().replace(/\.\d{3}Z$/, "Z");
  const index = state.readings.findIndex((item) => item.node_id === reading.node_id && item.ts === bucketTime);
  const liveReading = {
    ...reading,
    ...(state.locationSources.has(reading.node_id)
      ? { location_source: state.locationSources.get(reading.node_id) }
      : {}),
    liveReceivedAtMs: Date.now(),
  };
  const normalized = {
    ...liveReading,
    ts: bucketTime,
  };
  state.latestLiveReadings.set(reading.node_id, liveReading);
  if (index >= 0) state.readings[index] = { ...state.readings[index], ...normalized };
  else state.readings.push(normalized);
  state.readings = state.readings.filter((item) => Date.parse(item.ts) >= Date.now() - 24 * 60 * 60 * 1000);
  state.coverageDirty = true;
  renderDataCoverage();
}

async function syncNodeStatuses() {
  try {
    const response = await fetch("/api/nodes", { cache: "no-store" });
    if (!response.ok) throw new Error(`Node status request failed (HTTP ${response.status}).`);
    const payload = await response.json();
    if (!Array.isArray(payload.nodes)) throw new Error("Node status response is malformed.");
    const syncedAtMs = Date.now();
    state.nodeStatuses = new Map(payload.nodes.map((node) => [
      node.node_id,
      { ...node, syncedAtMs },
    ]));
    refreshNodeStatuses();
  } catch (error) {
    console.warn("Could not sync node statuses", error);
  }
}

function upsertLiveEvent(packet) {
  if (packet.event_id === null || packet.event_id === undefined) return;
  const index = state.events.findIndex(
    (event) => String(event.id) === String(packet.event_id),
  );
  if (index >= 0) {
    state.events[index] = {
      ...state.events[index],
      end_ts: packet.end_ts || state.events[index].end_ts,
      severity: packet.severity || state.events[index].severity,
    };
  } else {
    state.events.unshift({
      ...packet,
      id: packet.event_id,
      start_ts: packet.start_ts || packet.ts,
      end_ts: packet.end_ts || packet.ts,
    });
  }
  state.events = state.events.slice(0, 200);
  state.eventLaneDirty = true;
  renderLog();
}

function connectWebSocket() {
  if (state.ws && (state.ws.readyState === WebSocket.OPEN || state.ws.readyState === WebSocket.CONNECTING)) return;
  const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
  const socket = new WebSocket(`${protocol}//${window.location.host}/ws`);
  state.ws = socket;
  socket.addEventListener("open", () => {
    state.connectionLost = false;
    state.wsConnectedAt = Date.now();
    setConnectionStatus();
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
    state.lastMessageAt = Date.now();
    setConnectionStatus();
    mergeReading(packet);
    if ((packet.event_label && packet.event_label !== "Normal") || packet.is_fault) {
      upsertLiveEvent(packet);
    }
    if (state.selectedTime === null) renderMapData(true);
  });
  socket.addEventListener("close", () => {
    setConnectionStatus(true);
    state.reconnectTimer = window.setTimeout(connectWebSocket, 2500);
  });
  socket.addEventListener("error", () => {
    setConnectionStatus(true);
    socket.close();
  });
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
  renderLog();
}

function selectedTimeForSlider(value) {
  const range = $("#history-slider");
  const fraction = Math.max(0, Math.min(1, Number(value) / Number(range.max)));
  return state.historyStart + (state.historyEnd - state.historyStart) * fraction;
}

function shouldAutoCollapseLegend() {
  return window.innerWidth < 1100 || (state.eventsOpen && window.innerWidth < 1440);
}

function updateLegendCollapse() {
  const collapsed = shouldAutoCollapseLegend() || !state.legendExpanded;
  const legend = $("#map-legend");
  legend.classList.toggle("is-collapsed", collapsed);
  $("#legend-toggle").setAttribute("aria-expanded", String(!collapsed));
}

function closeThemeMenu(restoreFocus = false) {
  const toggle = $("#theme-menu-toggle");
  $("#theme-menu").hidden = true;
  toggle.setAttribute("aria-expanded", "false");
  if (restoreFocus) toggle.focus({ preventScroll: true });
}

function openThemeMenu() {
  const toggle = $("#theme-menu-toggle");
  const menu = $("#theme-menu");
  menu.hidden = false;
  toggle.setAttribute("aria-expanded", "true");
  const activeOption = menu.querySelector(`[data-theme-mode="${state.themeMode}"]`);
  (activeOption || menu.querySelector(".theme-option")).focus({ preventScroll: true });
}

function setEventsOpen(open) {
  state.eventsOpen = open;
  $(".workspace").classList.toggle("events-open", open);
  const drawer = $("#log-drawer");
  drawer.classList.toggle("is-open", open);
  drawer.setAttribute("aria-hidden", String(!open));
  if (open) drawer.removeAttribute("inert");
  else drawer.setAttribute("inert", "");
  $("#events-toggle").setAttribute("aria-expanded", String(open));
  updateLegendCollapse();
  if (open) $("#events-close").focus({ preventScroll: true });
  else $("#events-toggle").focus({ preventScroll: true });
}

function renderNodeOptions() {
  const list = $("#node-options-list");
  if (!list) return;
  list.replaceChildren();
  const masterRow = document.createElement("label");
  masterRow.className = "node-option";
  const master = document.createElement("input");
  master.type = "checkbox";
  master.className = "node-option-checkbox";
  master.dataset.nodeCategory = "all";
  const masterText = document.createElement("span");
  masterText.textContent = "All nodes";
  masterRow.append(master, masterText);
  list.append(masterRow);

  const divider = document.createElement("div");
  divider.className = "node-option-divider";
  divider.setAttribute("aria-hidden", "true");
  list.append(divider);

  for (const { value, label } of NODE_CATEGORY_OPTIONS) {
    const row = document.createElement("label");
    row.className = "node-option";
    const checkbox = document.createElement("input");
    checkbox.type = "checkbox";
    checkbox.className = "node-option-checkbox";
    checkbox.dataset.nodeCategory = value;
    const text = document.createElement("span");
    text.textContent = label;
    row.append(checkbox, text);
    list.append(row);
  }
  list.querySelector('[data-node-category="all"]').addEventListener("change", () => {
    state.nodeCategories = new Set(ALL_NODE_CATEGORIES);
    updateNodeFilter();
  });
  list.querySelectorAll("[data-node-category]:not([data-node-category='all'])").forEach((checkbox) => {
    checkbox.addEventListener("change", () => {
      if (checkbox.checked) state.nodeCategories.add(checkbox.dataset.nodeCategory);
      else state.nodeCategories.delete(checkbox.dataset.nodeCategory);
      updateNodeFilter();
    });
  });
  syncNodeOptions();
}

function syncNodeOptions() {
  const list = $("#node-options-list");
  const count = state.nodeCategories.size;
  const master = list.querySelector('[data-node-category="all"]');
  if (master) {
    master.checked = count === NODE_CATEGORY_OPTIONS.length;
    master.indeterminate = count > 0 && count < NODE_CATEGORY_OPTIONS.length;
  }
  list.querySelectorAll("[data-node-category]:not([data-node-category='all'])").forEach((checkbox) => {
    checkbox.checked = state.nodeCategories.has(checkbox.dataset.nodeCategory);
  });
}

function updateNodeFilter() {
  const selected = NODE_CATEGORY_OPTIONS.filter((option) => state.nodeCategories.has(option.value));
  const summary = selected.length === NODE_CATEGORY_OPTIONS.length
    ? "All nodes"
    : selected.length === 0
      ? "No nodes"
      : selected.length === 1
        ? selected[0].label
        : selected.map((option) => option.summary).join(" + ");
  $("#node-filter-label").textContent = summary;
  $("#node-filter").setAttribute("aria-label", `Filter nodes: ${summary}`);
  state.eventLaneDirty = true;
  state.coverageDirty = true;
  syncNodeOptions();
  renderMapData();
  renderLog();
}

function setupControls() {
  document.querySelectorAll("[data-layer]").forEach((button) => {
    button.addEventListener("click", () => {
      state.layer = button.dataset.layer;
      document.querySelectorAll("[data-layer]").forEach((item) => {
        item.setAttribute("aria-pressed", String(item === button));
      });
      updateKpiLayerEmphasis();
      renderMapData();
    });
  });
  $("#node-filter").addEventListener("click", () => {
    const options = $("#node-options");
    const open = options.hidden;
    options.hidden = !open;
    $("#node-filter").setAttribute("aria-expanded", String(open));
    if (open) {
      renderNodeOptions();
      $("#node-options-list").querySelector(".node-option-checkbox").focus({ preventScroll: true });
    }
  });
  $("#node-options-list").addEventListener("keydown", (event) => {
    const options = [...$("#node-options-list").querySelectorAll(".node-option-checkbox")];
    const currentIndex = options.indexOf(document.activeElement);
    let nextIndex;
    if (event.key === "ArrowDown") nextIndex = (currentIndex + 1) % options.length;
    else if (event.key === "ArrowUp") nextIndex = (currentIndex - 1 + options.length) % options.length;
    else if (event.key === "Home") nextIndex = 0;
    else if (event.key === "End") nextIndex = options.length - 1;
    else if (event.key === "Escape") {
      event.preventDefault();
      event.stopPropagation();
      $("#node-options").hidden = true;
      $("#node-filter").setAttribute("aria-expanded", "false");
      $("#node-filter").focus({ preventScroll: true });
      return;
    } else {
      return;
    }
    event.preventDefault();
    options[nextIndex].focus({ preventScroll: true });
  });
  $("#events-toggle").addEventListener("click", () => setEventsOpen(!state.eventsOpen));
  $("#events-close").addEventListener("click", () => setEventsOpen(false));
  window.addEventListener("keydown", (event) => {
    if (event.key === "Escape") {
      if (!$("#theme-menu").hidden) {
        event.preventDefault();
        event.stopPropagation();
        closeThemeMenu();
        return;
      }
      if (!$("#node-options").hidden) {
        event.preventDefault();
        event.stopPropagation();
        $("#node-options").hidden = true;
        $("#node-filter").setAttribute("aria-expanded", "false");
        $("#node-filter").focus({ preventScroll: true });
        return;
      }
      if (state.activePopup && state.infoWindow) {
        event.preventDefault();
        event.stopPropagation();
        closeInfoWindow();
        return;
      }
      if (state.eventsOpen) {
        event.preventDefault();
        event.stopPropagation();
        setEventsOpen(false);
      }
      return;
    }
    const target = event.target;
    const editing = target instanceof HTMLElement
      && (target.isContentEditable || target.matches("input, textarea, select"));
    if (editing) return;
    if (event.code === "Space") {
      event.preventDefault();
      $("#playback-toggle").click();
    } else if (event.key === "ArrowLeft" || event.key === "ArrowRight") {
      event.preventDefault();
      stopPlayback();
      const slider = $("#history-slider");
      const step = event.key === "ArrowLeft" ? -1 : 1;
      const next = Math.max(0, Math.min(Number(slider.max), Number(slider.value) + step));
      slider.value = String(next);
      setSelectedTime(next >= Number(slider.max) ? null : selectedTimeForSlider(next));
    }
  }, true);
  document.querySelectorAll(".event-filter").forEach((button) => {
    button.addEventListener("click", () => {
      state.eventFilter = button.dataset.eventFilter;
      document.querySelectorAll(".event-filter").forEach((item) => {
        const selected = item === button;
        item.classList.toggle("is-selected", selected);
        item.setAttribute("aria-pressed", String(selected));
      });
      renderLog();
    });
  });
  $("#heatmap-opacity").addEventListener("input", (event) => {
    state.heatmapOpacity = Number(event.target.value) / 100;
    scheduleSurfaceUpdate();
  });
  $("#heatmap-opacity").value = String(Math.round(HEATMAP_ALPHA[state.resolvedTheme] * 100));
  $("#legend-toggle").addEventListener("click", () => {
    if (shouldAutoCollapseLegend()) return;
    state.legendExpanded = !state.legendExpanded;
    updateLegendCollapse();
  });
  window.addEventListener("resize", updateLegendCollapse);
  $("#theme-toggle").addEventListener("click", () => {
    applyTheme(state.resolvedTheme === "dark" ? "light" : "dark");
  });
  $("#theme-menu-toggle").addEventListener("click", () => {
    if ($("#theme-menu").hidden) openThemeMenu();
    else closeThemeMenu();
  });
  $("#theme-menu").addEventListener("click", (event) => {
    const option = event.target.closest("[data-theme-mode]");
    if (!option) return;
    applyTheme(option.dataset.themeMode);
    closeThemeMenu(true);
  });
  $("#theme-menu").addEventListener("keydown", (event) => {
    const options = [...$("#theme-menu").querySelectorAll(".theme-option")];
    const currentIndex = options.indexOf(document.activeElement);
    let nextIndex;
    if (event.key === "ArrowDown") nextIndex = (currentIndex + 1) % options.length;
    else if (event.key === "ArrowUp") nextIndex = (currentIndex - 1 + options.length) % options.length;
    else if (event.key === "Home") nextIndex = 0;
    else if (event.key === "End") nextIndex = options.length - 1;
    else if (event.key === "Escape") {
      event.preventDefault();
      event.stopPropagation();
      closeThemeMenu(true);
      return;
    } else {
      return;
    }
    event.preventDefault();
    options[nextIndex].focus({ preventScroll: true });
  });
  document.addEventListener("click", (event) => {
    if (!$("#theme-control").contains(event.target) && !$("#theme-menu").hidden) {
      closeThemeMenu();
    }
    if (!$("#node-select").contains(event.target) && !$("#node-options").hidden) {
      $("#node-options").hidden = true;
      $("#node-filter").setAttribute("aria-expanded", "false");
    }
  });
  const systemTheme = window.matchMedia("(prefers-color-scheme: dark)");
  systemTheme.addEventListener("change", () => {
    if (state.themeMode === "system") applyTheme("system");
  });
  updateThemeChrome();
  updateKpiLayerEmphasis();
  updateLegendCollapse();
  $("#history-slider").addEventListener("input", (event) => {
    stopPlayback();
    const value = Number(event.target.value);
    const time = value >= Number(event.target.max) ? Date.now() : selectedTimeForSlider(value);
    showTimelineTimeTooltip(time);
    setSelectedTime(value >= Number(event.target.max) ? null : selectedTimeForSlider(value));
  });
  $("#history-slider").addEventListener("change", hideTimelineTooltip);
  $(".timeline-track").addEventListener("pointermove", (event) => {
    const time = timelineTimeAtClientX(event.clientX);
    if (time !== null) showTimelineTimeTooltip(time, event.clientX);
  });
  $(".timeline-track").addEventListener("pointerleave", hideTimelineTooltip);
  $("#playback-speed").addEventListener("change", (event) => {
    state.playbackSpeed = Number(event.target.value);
    if (state.playbackTimer) {
      stopPlayback();
      $("#playback-toggle").click();
    }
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
    }, 350 / state.playbackSpeed);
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
  const eventsAtRequest = new Map(state.events.map((event) => [String(event.id), event]));
  const response = await fetch("/api/history", { cache: "no-store" });
  if (!response.ok) throw new Error(`History request failed (HTTP ${response.status}).`);
  const history = await response.json();
  state.historyStart = Date.parse(history.start_ts);
  state.historyEnd = Date.parse(history.end_ts);
  state.eventLaneDirty = true;
  state.coverageDirty = true;
  const historyReadings = Array.isArray(history.readings)
    ? [...history.readings]
    : [];
  for (const liveReading of state.latestLiveReadings.values()) {
    const liveTimestamp = Date.parse(liveReading.ts);
    if (liveTimestamp < state.historyStart || liveTimestamp > state.historyEnd) continue;
    const bucket = Math.floor(liveTimestamp / 60000) * 60000;
    const bucketTime = new Date(bucket).toISOString().replace(/\.\d{3}Z$/, "Z");
    const bucketedLiveReading = { ...liveReading, ts: bucketTime };
    const existing = historyReadings.findIndex(
      (reading) => reading.node_id === liveReading.node_id && reading.ts === bucketTime,
    );
    if (existing >= 0) historyReadings[existing] = bucketedLiveReading;
    else historyReadings.push(bucketedLiveReading);
  }
  state.readings = historyReadings
    .map((reading) => ({
      ...reading,
      ...(state.locationSources.has(reading.node_id)
        ? { location_source: state.locationSources.get(reading.node_id) }
        : {}),
    }));
  const mergedEvents = new Map(
    (Array.isArray(history.events) ? history.events : [])
      .map((event) => [String(event.id), event]),
  );
  for (const event of state.events) {
    const eventId = String(event.id);
    if (eventsAtRequest.get(eventId) !== event) mergedEvents.set(eventId, event);
  }
  state.events = [...mergedEvents.values()];
  state.historyLoaded = true;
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
  markStartup("history-rendered");
}

async function initialize() {
  setupControls();
  state.statusTimer = window.setInterval(() => {
    setConnectionStatus();
    refreshNodeStatuses();
  }, 1000);
  syncNodeStatuses();
  state.nodeStatusPollTimer = window.setInterval(syncNodeStatuses, 5000);
  setConnectionStatus();
  startMapRevealDeadline();
  try {
    let historyFailed = false;
    let historyError;
    const historyPromise = loadHistory().catch((error) => {
      historyFailed = true;
      historyError = error;
    });
    connectWebSocket();
    const config = await window.__anmConfigPromise;
    markStartup("config-received");
    const { Map, InfoWindow, AdvancedMarkerElement } = await loadGoogleMaps(config.google_maps_api_key);
    state.Map = Map;
    state.InfoWindow = InfoWindow;
    state.AdvancedMarkerElement = AdvancedMarkerElement;
    state.mapId = config.map_id || undefined;
    state.map = createMap();
    markStartup("map-created");
    attachMapLifecycleListeners(state.map);
    installHeatmapOverlay();
    state.mapInitialPaintPending = true;
    state.infoWindow = createInfoWindow();
    window.requestAnimationFrame(() => {
      if (!state.map) return;
      state.mapInitialPaintPending = false;
      renderMapData();
    });
    await historyPromise;
    if (historyFailed) throw historyError;
  } catch (error) {
    console.error("Dashboard initialization failed", error);
    showError(error.message || "The dashboard could not be initialized.");
    setConnectionStatus(true);
  }
}

initialize();
