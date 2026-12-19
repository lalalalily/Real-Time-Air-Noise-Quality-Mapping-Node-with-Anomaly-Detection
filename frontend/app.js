"use strict";

performance.mark("anm:script-start");

const STALE_AFTER_MS = 15000;
const OFFLINE_AFTER_MS = 60000;
const MAP_REVEAL_TIMEOUT_MS = 8000;
const COLOR_STOPS = Object.freeze({
  gas_ratio: Object.freeze([
    Object.freeze({ at: 0, color: "#d9514c" }),
    Object.freeze({ at: 0.3, color: "#ec9a48" }),
    Object.freeze({ at: 0.62, color: "#d2c75b" }),
    Object.freeze({ at: 0.83, color: "#4cae89" }),
    Object.freeze({ at: 1, color: "#4cae89" }),
  ]),
  noise_idx: Object.freeze([
    Object.freeze({ at: 0, color: "#4cae89" }),
    Object.freeze({ at: 0.35, color: "#d2c75b" }),
    Object.freeze({ at: 0.65, color: "#ec9a48" }),
    Object.freeze({ at: 0.82, color: "#d9514c" }),
    Object.freeze({ at: 1, color: "#d9514c" }),
  ]),
});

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
  trails: [],
  historyStart: null,
  historyEnd: null,
  selectedTime: null,
  layer: "gas_ratio",
  filter: "all",
  playbackTimer: null,
  ws: null,
  wsConnectedAt: null,
  lastMessageAt: null,
  connectionLost: false,
  reconnectTimer: null,
  refreshTimer: null,
  statusTimer: null,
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
  timeZoneName: "short",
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

function setConnectionStatus(disconnected = false) {
  if (disconnected) state.connectionLost = true;
  const pill = $("#connection-status");
  const connected = state.ws && state.ws.readyState === WebSocket.OPEN;
  pill.classList.remove("live", "idle", "disconnected", "connecting");
  if (connected) {
    state.connectionLost = false;
    const age = state.lastMessageAt === null ? null : Date.now() - state.lastMessageAt;
    if (age !== null && age <= STALE_AFTER_MS) {
      pill.classList.add("live");
      $("#connection-label").textContent = `Live · Updated ${Math.floor(age / 1000)}s ago`;
    } else {
      pill.classList.add("idle");
      $("#connection-label").textContent = age === null
        ? "Idle · waiting"
        : `Idle · ${Math.floor(age / 1000)}s ago`;
    }
    pill.title = age !== null && age > OFFLINE_AFTER_MS
      ? "The WebSocket is connected; telemetry has not arrived recently."
      : "";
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
  const stops = COLOR_STOPS[state.layer];
  $("#legend-title").textContent = noise ? "Noise level (dB)" : "Air quality (gas ratio)";
  $("#legend-low").textContent = noise ? "Lower = quieter" : "Lower = worse";
  $("#legend-high").textContent = noise ? "Higher = worse" : "Higher = better";
  $(".legend-gradient").style.background = `linear-gradient(90deg, ${stops
    .map((stop) => `${stop.color} ${stop.at * 100}%`)
    .join(", ")})`;
  $("#kpi-air").textContent = formatValue(numericAverage(currentReadings(), "gas_ratio"), 2);
  $("#kpi-noise").textContent = formatValue(numericAverage(currentReadings(), "noise_idx"));
}

function updateKpiLayerEmphasis() {
  document.querySelectorAll("[data-kpi-layer]").forEach((metric) => {
    metric.classList.toggle("is-active", metric.dataset.kpiLayer === state.layer);
  });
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
  if (!state.map || state.initialBoundsFitted || state.initialBoundsFitScheduled) return;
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
      map.setOptions({ maxZoom: 14 });
      google.maps.event.addListenerOnce(map, "idle", () => {
        if (state.map !== map) return;
        if (map.getZoom() > 14) map.setZoom(14);
        map.setOptions({ maxZoom: undefined });
      });
      map.fitBounds(bounds, { top: 80, right: 80, bottom: 120, left: 80 });
      state.initialBoundsFitted = true;
      state.initialBoundsFitScheduled = false;
    });
    state.initialBoundsFrames.add(secondFrame);
  });
  state.initialBoundsFrames.add(firstFrame);
}

function createInfoWindow() {
  const infoWindow = new state.InfoWindow({ maxWidth: 280 });
  state.mapListeners.push(infoWindow.addListener("closeclick", () => {
    state.activePopup = null;
  }));
  return infoWindow;
}

function openInfoWindow(reading, marker = state.markers.get(reading.node_id), source = "reading") {
  if (!marker || !state.infoWindow) return;
  state.activePopup = { nodeId: reading.node_id, reading, source };
  state.infoWindow.setContent(infoContent(reading));
  state.infoWindow.open({ map: state.map, anchor: marker });
}

function removeMarkerListener(nodeId) {
  const listener = state.markerListeners.get(nodeId);
  if (listener) google.maps.event.removeListener(listener);
  state.markerListeners.delete(nodeId);
}

function updateMarkers(readings, animateMobile = false) {
  const visible = new Set();
  for (const reading of readings) {
    const lat = Number(reading.lat);
    const lng = Number(reading.lon);
    if (!hasMapPosition(reading)) continue;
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
      state.markerListeners.set(reading.node_id, marker.addListener("click", () => {
        const latest = currentReadings().find((item) => item.node_id === reading.node_id) || reading;
        openInfoWindow(latest, marker);
      }));
      state.markers.set(reading.node_id, marker);
      state.markerTargets.set(reading.node_id, position);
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
      marker.content = markerContent(reading);
    }
    marker.title = `${reading.node_id}${anomalyOf(reading) ? " · Alert" : ""}`;
  }
  for (const [nodeId, marker] of state.markers) {
    if (!visible.has(nodeId)) {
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
  const normalized = state.layer === "noise_idx"
    ? Math.max(0, Math.min(1, (value - 25) / 60))
    : Math.max(0, Math.min(1, (value - 0.45) / 0.55));
  let color = COLOR_STOPS[state.layer][0].color;
  for (const stop of COLOR_STOPS[state.layer]) {
    if (normalized < stop.at) break;
    color = stop.color;
  }
  return color;
}

function updateSurface(readings) {
  state.map.data.forEach((feature) => state.map.data.remove(feature));
  const samples = readings
    .filter((reading) => (
      hasMapPosition(reading)
      && reading[state.layer] !== null
      && reading[state.layer] !== undefined
    ))
    .map((reading) => ({
      lat: Number(reading.lat),
      lng: Number(reading.lon),
      value: Number(reading[state.layer]),
    }))
    .filter((item) => Number.isFinite(item.lat) && Number.isFinite(item.lng) && Number.isFinite(item.value));
  if (!samples.length) {
    state.heatmapReady = true;
    markStartup("heatmap-drawn");
    revealMapContent();
    return;
  }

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
    updateSurface(currentReadings());
  });
}

function updateSummary(readings) {
  $("#kpi-nodes").textContent = String(readings.length);
  $("#kpi-air").textContent = formatValue(numericAverage(readings, "gas_ratio"), 2);
  $("#kpi-noise").textContent = formatValue(numericAverage(readings, "noise_idx"));
}

function renderMapData(animateMobile = false) {
  const readings = currentReadings();
  if (!state.map || !state.AdvancedMarkerElement || !state.mapRevealRequested) {
    updateSummary(readings);
    displayLayer();
    return;
  }
  if (state.mapInitialPaintPending) {
    updateSummary(readings);
    displayLayer();
    return;
  }
  updateMarkers(readings, animateMobile);
  fitInitialMapBounds(readings);
  updateTrails();
  scheduleSurfaceUpdate();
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
  $("#header-event-count").textContent = String(events.length);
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
    openInfoWindow({
      ...event,
      ts: eventTime(event),
      event_label: event.event_label,
    }, marker, "event");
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
  const normalized = {
    ...reading,
    ...(state.locationSources.has(reading.node_id)
      ? { location_source: state.locationSources.get(reading.node_id) }
      : {}),
    ts: bucketTime,
  };
  state.latestLiveReadings.set(reading.node_id, normalized);
  if (index >= 0) state.readings[index] = { ...state.readings[index], ...normalized };
  else state.readings.push(normalized);
  state.readings = state.readings.filter((item) => Date.parse(item.ts) >= Date.now() - 24 * 60 * 60 * 1000);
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
}

function selectedTimeForSlider(value) {
  const range = $("#history-slider");
  const fraction = Math.max(0, Math.min(1, Number(value) / Number(range.max)));
  return state.historyStart + (state.historyEnd - state.historyStart) * fraction;
}

function shouldAutoCollapseLegend() {
  return window.innerWidth < 1100;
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
  $("#node-filter").addEventListener("change", (event) => {
    state.filter = event.target.value;
    renderMapData();
  });
  $("#events-toggle").addEventListener("click", () => setEventsOpen(!state.eventsOpen));
  $("#events-close").addEventListener("click", () => setEventsOpen(false));
  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape" && state.eventsOpen) setEventsOpen(false);
  });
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
  const eventsAtRequest = new Map(state.events.map((event) => [String(event.id), event]));
  const response = await fetch("/api/history", { cache: "no-store" });
  if (!response.ok) throw new Error(`History request failed (HTTP ${response.status}).`);
  const history = await response.json();
  state.historyStart = Date.parse(history.start_ts);
  state.historyEnd = Date.parse(history.end_ts);
  const historyReadings = Array.isArray(history.readings)
    ? [...history.readings]
    : [];
  for (const liveReading of state.latestLiveReadings.values()) {
    const liveTimestamp = Date.parse(liveReading.ts);
    if (liveTimestamp < state.historyStart || liveTimestamp > state.historyEnd) continue;
    const existing = historyReadings.findIndex(
      (reading) => reading.node_id === liveReading.node_id && reading.ts === liveReading.ts,
    );
    if (existing >= 0) historyReadings[existing] = liveReading;
    else historyReadings.push(liveReading);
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
  state.statusTimer = window.setInterval(setConnectionStatus, 1000);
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
    state.mapInitialPaintPending = true;
    state.infoWindow = createInfoWindow();
    window.requestAnimationFrame(() => {
      if (!state.map) return;
      state.mapInitialPaintPending = false;
      renderMapData();
    });
    await historyPromise;
    if (historyFailed) throw historyError;
    state.refreshTimer = window.setInterval(refreshSnapshot, 60000);
  } catch (error) {
    console.error("Dashboard initialization failed", error);
    showError(error.message || "The dashboard could not be initialized.");
    setConnectionStatus(true);
  }
}

initialize();
