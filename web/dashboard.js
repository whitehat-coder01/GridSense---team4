const $ = (id) => document.getElementById(id);
const view = document.body.dataset.view;
const number = (value, digits = 0) => Number(value || 0).toLocaleString(undefined, { maximumFractionDigits: digits });
let history = [];
let currentMeter = "MTR-00001";

function setConnection(connected) {
  const badge = document.querySelector(".live");
  if (!badge) return;
  badge.classList.toggle("disconnected", !connected);
  $("connection").textContent = connected ? "LIVE" : "RECONNECTING";
}

function drawLoadChart(transformers) {
  const canvas = $("load-chart");
  if (!canvas) return;
  const ratio = window.devicePixelRatio || 1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = rect.width * ratio;
  canvas.height = rect.height * ratio;
  const ctx = canvas.getContext("2d");
  ctx.scale(ratio, ratio);
  const width = rect.width, height = rect.height;
  const left = 36, right = 10, top = 12, bottom = 22;
  const graphWidth = width - left - right, graphHeight = height - top - bottom;
  const peak = Math.max(100, ...history.flatMap((entry) => entry.values), 100) * 1.15;
  ctx.clearRect(0, 0, width, height);
  ctx.font = "9px DM Mono, monospace";
  ctx.fillStyle = "#789086";
  ctx.strokeStyle = "#263a32";
  ctx.lineWidth = 1;
  for (let i = 0; i <= 4; i++) {
    const y = top + graphHeight * i / 4;
    ctx.beginPath(); ctx.moveTo(left, y); ctx.lineTo(width - right, y); ctx.stroke();
    ctx.fillText(`${Math.round(peak * (1 - i / 4))} kW`, 0, y + 3);
  }
  const thresholdY = top + graphHeight * (1 - 0.9);
  ctx.setLineDash([4, 4]); ctx.strokeStyle = "#f5c46b88";
  ctx.beginPath(); ctx.moveTo(left, thresholdY); ctx.lineTo(width - right, thresholdY); ctx.stroke();
  ctx.setLineDash([]);
  const entries = history.slice(-24);
  const drawLine = (key, color) => {
    if (entries.length < 2) return;
    ctx.beginPath(); ctx.strokeStyle = color; ctx.lineWidth = 2;
    entries.forEach((entry, index) => {
      const x = left + graphWidth * index / (entries.length - 1);
      const y = top + graphHeight * (1 - Math.min(entry[key], peak) / peak);
      index ? ctx.lineTo(x, y) : ctx.moveTo(x, y);
    });
    ctx.stroke();
  };
  drawLine("actual", "#68daca");
  drawLine("forecast", "#b19aff");
  if (entries.length) {
    ctx.fillStyle = "#789086";
    ctx.fillText("Recent live windows", left, height - 4);
  }
}

function updateOps(snapshot) {
  const metrics = snapshot.metrics || {};
  $("stream-eps").textContent = number(metrics.stream_eps || metrics.valid_total || 0);
  $("lag").textContent = number(metrics.consumer_lag || 0);
  $("ai-p95").textContent = `${number(metrics.ai_p95_ms || 0, 1)} ms`;
  $("e2e-p95").textContent = `${number(metrics.e2e_p95_ms || 0, 1)} ms`;
  $("clients").textContent = number(metrics.ws_clients || 0);
  $("last-update").textContent = metrics.last_event_at ? `Updated ${new Date(metrics.last_event_at).toLocaleTimeString()}` : "Awaiting first event";

  const transformers = snapshot.transformers || [];
  const sum = (field) => transformers.reduce((total, item) => total + Number(item[field] || 0), 0);
  if (transformers.length) {
    const actual = sum("load_kw"), forecast = sum("forecast_15m_kw");
    history.push({ actual, forecast, values: [actual, forecast] });
    history = history.slice(-24);
  }
  drawLoadChart(transformers);

  $("feeders").innerHTML = snapshot.feeders?.length ? snapshot.feeders.map((item) => {
    const pct = Math.min(100, Math.max(0, Number(item.load_pct || 0)));
    const level = pct >= 100 ? "danger" : pct >= 90 ? "warn" : "";
    const status = pct >= 100 ? "OVERLOAD" : pct >= 90 ? "THROTTLING" : "NORMAL";
    return `<tr><td>${escapeHtml(item.feeder_id)}</td><td>${number(item.load_kw, 1)} kW</td><td>${number(item.capacity_kw)} kW</td><td class="util-cell"><div class="util-track"><span class="${level}" style="width:${pct}%"></span></div><small>${number(pct, 1)}%</small></td><td><span class="status-label ${level}">${status}</span></td></tr>`;
  }).join("") : '<tr><td colspan="5" class="empty-state">Waiting for events from the simulator</td></tr>';

  const alerts = snapshot.alerts || [];
  $("alert-count").textContent = alerts.length;
  $("alerts").innerHTML = alerts.length ? alerts.slice(0, 8).map((alert) => `
    <div class="alert-item ${alert.severity === "critical" ? "critical" : ""}">
      <time>${alert.timestamp ? new Date(alert.timestamp).toLocaleTimeString() : "LIVE"}</time>
      <strong>${escapeHtml(alert.type || "Grid notice").replaceAll("_", " ")}</strong>
      <span>${escapeHtml(alert.message || "")}</span>
    </div>`).join("") : '<div class="empty-state">No active alerts. Grid is within operating limits.</div>';

  const actions = transformers.filter((item) => item.throttled);
  $("transformers").innerHTML = actions.length ? actions.slice(0, 8).map((item) => `
    <div class="transformer-item"><strong>${escapeHtml(item.transformer_id)} · ${number(item.load_pct, 1)}%</strong>
      <span>${escapeHtml(item.driver_message || "Load balancing active")}<br>15-min forecast: ${number(item.forecast_15m_kw, 1)} / ${number(item.capacity_kw)} kW</span></div>`).join("") :
    '<div class="empty-state">No load-balancing action required.<br>Chargers are operating normally.</div>';
}

async function updateConsumer() {
  const response = await fetch(`/api/consumer?meter_id=${encodeURIComponent(currentMeter)}`);
  if (!response.ok) throw new Error("Unable to load energy summary");
  const data = await response.json();
  $("kwh").textContent = number(data.kwh_today, 3);
  $("bill").textContent = `₹${number(data.estimated_bill, 2)}`;
  $("tariff").innerHTML = `₹${number(data.tariff_per_kwh, 2)} <small>/ kWh</small>`;
  $("charger-status").textContent = data.charger_status === "charging slowed" ? "Charging balanced for the grid" : "Your connection is healthy";
  $("status-copy").textContent = data.charger_status === "charging slowed" ? "Your local transformer is busy. Charging has been gently slowed to keep the grid stable." : "GridSense is monitoring local demand and balancing the grid in real time.";
  $("status-icon").textContent = data.charger_status === "charging slowed" ? "↘" : "↗";
  $("usage-fill").style.width = `${Math.max(2, Math.min(100, data.kwh_today * 4))}%`;
  const latest = data.latest || {};
  $("voltage").innerHTML = latest.voltage_v ? `${number(latest.voltage_v, 1)} <small>V</small>` : "— <small>V</small>";
  $("power").innerHTML = latest.current_a && latest.voltage_v ? `${number(latest.current_a * latest.voltage_v * latest.power_factor / 1000, 2)} <small>kW</small>` : "— <small>kW</small>";
  $("reading-time").textContent = latest.timestamp ? new Date(latest.timestamp).toLocaleTimeString() : "Waiting";
  $("bookings").innerHTML = data.bookings.length ? data.bookings.map((item) => `<span class="booking-chip">${escapeHtml(item.station_id)} · ${escapeHtml(item.slot)} <span>CONFIRMED</span></span>`).join("") : '<span class="empty-state">No charging slots reserved yet.</span>';
}

function escapeHtml(value) {
  return String(value).replace(/[&<>"']/g, (char) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[char]));
}

function connect() {
  const scheme = location.protocol === "https:" ? "wss:" : "ws:";
  const socket = new WebSocket(`${scheme}//${location.host}/ws/live`);
  socket.addEventListener("open", () => setConnection(true));
  socket.addEventListener("message", async ({ data }) => {
    const message = JSON.parse(data);
    if (view === "ops") updateOps(message.snapshot || {});
    else {
      try { await updateConsumer(); } catch (error) { console.error(error); }
    }
  });
  socket.addEventListener("close", () => { setConnection(false); setTimeout(connect, 1500); });
  socket.addEventListener("error", () => socket.close());
}

function initConsumer() {
  const meterSelect = $("meter-select");
  meterSelect.innerHTML = Array.from({ length: 10 }, (_, index) => {
    const meter = `MTR-${String(index + 1).padStart(5, "0")}`;
    return `<option value="${meter}">${meter}</option>`;
  }).join("");
  meterSelect.value = currentMeter;
  meterSelect.addEventListener("change", async () => { currentMeter = meterSelect.value; await updateConsumer(); });
  $("station-select").innerHTML = Array.from({ length: 8 }, (_, index) => {
    const id = `ST-${String(index + 1).padStart(3, "0")}`;
    return `<option value="${id}">${id} · Kharghar</option>`;
  }).join("");
  $("booking-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const message = $("booking-message");
    const response = await fetch("/api/bookings", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ meter_id: currentMeter, station_id: $("station-select").value, slot: $("slot-select").value }),
    });
    message.textContent = response.ok ? "Charging slot reserved." : "Could not reserve this slot. Please try again.";
    if (response.ok) await updateConsumer();
  });
  updateConsumer().catch(console.error);
}

if (view === "consumer") initConsumer();
if (view === "ops") {
  setInterval(() => { $("clock").textContent = new Date().toLocaleTimeString(); }, 1000);
  $("clock").textContent = new Date().toLocaleTimeString();
}
window.addEventListener("resize", () => { if (view === "ops") drawLoadChart([]); });
connect();
