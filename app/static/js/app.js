const byId = (id) => document.getElementById(id);
const maxSamples = 50;

function makeChart(canvasId, datasets, maxValue = null) {
  return new Chart(byId(canvasId), { type: "line", data: { labels: [], datasets }, options: { responsive: true, maintainAspectRatio: false, animation: false, plugins: { legend: { labels: { color: "#cce6ee", font: { family: "DM Mono" } } } }, scales: { x: { ticks: { color: "#91b2c1" }, grid: { color: "#173d50" } }, y: { min: 0, ...(maxValue ? { max: maxValue } : {}), ticks: { color: "#91b2c1" }, grid: { color: "#173d50" } } } } });
}
const line = (label, color) => ({ label, data: [], borderColor: color, backgroundColor: `${color}20`, tension: .25, pointRadius: 0, borderWidth: 2, fill: false });
const temperatureChart = makeChart("temperature-chart", [line("Temperature (°C)", "#45d9d0")]);
// Auto-ranging allows sub-zero Celsius readings without an ADC scale.
delete temperatureChart.options.scales.y.min;
const turbidityChart = makeChart("turbidity-chart", [line("Raw ADC", "#63bde7"), line("Filtered ADC", "#45d9d0")], 4095);
const ultrasonicChart = makeChart("ultrasonic-chart", [line("Distance (cm)", "#45d9d0")]);

function push(chart, label, values) { chart.data.labels.push(label); values.forEach((value, index) => chart.data.datasets[index].data.push(value)); if (chart.data.labels.length > maxSamples) { chart.data.labels.shift(); chart.data.datasets.forEach((dataset) => dataset.data.shift()); } chart.update("none"); }
function text(id, value) { byId(id).textContent = value; }
function adc(value) { return Number(value).toFixed(0); }

let classificationExpiry;
function updateClassification(turbidity, classification) {
  window.clearTimeout(classificationExpiry);
  const label = classification?.class_id === 0 ? "Agua limpia"
    : classification?.class_id === 1 ? "Agua turbia" : null;
  const available = classification?.available === true && label && classification.label === label
    && Number.isInteger(turbidity?.raw) && turbidity.raw >= 0 && turbidity.raw <= 4095
    && Number.isFinite(turbidity.filtered);
  text("water-classification", available ? label : "Clasificación no disponible");
  if (available) {
    // Rejected telemetry never reaches the browser. Expire the estimate if updates stop.
    classificationExpiry = window.setTimeout(updateClassification, 5000);
  }
}

function updateTelemetry(data) {
  updateClassification(data?.turbidity, data?.classification);
  const temperature = data.temperature;
  const turbidity = data.turbidity;
  const ultrasonic = data.ultrasonic;
  if (!temperature || !turbidity || !ultrasonic) return;
  const sequence = data.sequence_id;
  const temperatureIsValid = temperature.valid === true
    && typeof temperature.temperature_c === "number" && Number.isFinite(temperature.temperature_c);
  const temperatureValue = temperatureIsValid ? temperature.temperature_c : null;
  const temperatureDisplay = temperatureIsValid ? `${temperatureValue.toFixed(2)} °C` : "—";
  const temperatureStatus = temperatureIsValid ? "VALID READING" : "UNAVAILABLE / WAITING FOR SENSOR";
  text("overview-temperature", temperatureDisplay);
  text("temperature-value", temperatureDisplay);
  text("overview-temperature-status", temperatureStatus);
  text("temperature-status", temperatureStatus);
  text("overview-turbidity-filtered", adc(turbidity.filtered)); text("overview-turbidity-raw", `RAW ${adc(turbidity.raw)}`); text("turbidity-filtered", adc(turbidity.filtered)); text("turbidity-raw", `RAW ${adc(turbidity.raw)}`);
  const valid = ultrasonic.valid === true && Number.isFinite(Number(ultrasonic.distance_cm));
  const distance = valid ? `${Number(ultrasonic.distance_cm).toFixed(2)} cm` : "UNAVAILABLE";
  const state = valid ? (ultrasonic.acquisition_valid === false ? "LAST ECHO MISSED · HOLDING VALUE" : "VALID READING") : "SENSOR UNAVAILABLE";
  text("overview-ultrasonic-distance", distance); text("overview-ultrasonic-validity", state); text("ultrasonic-distance", distance); text("ultrasonic-validity", state);
  text("sequence-id", sequence ?? "—"); text("latency-ms", `${Number(data.latency_ms ?? 0).toFixed(2)} ms`); text("packet-loss", `${Number(data.packet_loss_percent ?? 0).toFixed(2)} %`); text("last-update", data.server_timestamp ? `Last packet: ${new Date(data.server_timestamp).toLocaleString()}` : "Packet received"); text("system-state", "TELEMETRY RECEIVING");
  push(temperatureChart, sequence, [temperatureValue]); push(turbidityChart, sequence, [turbidity.raw, turbidity.filtered]); push(ultrasonicChart, sequence, [valid ? Number(ultrasonic.distance_cm) : null]);
}

let socket;
function setConnectionState(connected) {
  updateClassification();
  const badge = byId("ws-status");
  badge.classList.toggle("connected", connected);
  badge.innerHTML = `<span></span>WS // ${connected ? "CONNECTED" : "DISCONNECTED"}`;
  if (!connected) text("system-state", "WEBSOCKET DISCONNECTED");
}
function connectWebSocket() { const protocol = location.protocol === "https:" ? "wss" : "ws"; socket = new WebSocket(`${protocol}://${location.host}/ws/telemetria`); socket.addEventListener("open", () => setConnectionState(true)); socket.addEventListener("close", () => { setConnectionState(false); window.setTimeout(connectWebSocket, 2000); }); socket.addEventListener("message", (event) => { try { updateTelemetry(JSON.parse(event.data)); } catch (_) { updateClassification(); } }); }
function sendLed(action) { if (socket?.readyState !== WebSocket.OPEN) return; socket.send(JSON.stringify({ action })); text("led-state", `LAST COMMAND: ${action} REQUESTED`); }
byId("led-on").addEventListener("click", () => sendLed("ON"));
byId("led-off").addEventListener("click", () => sendLed("OFF"));

connectWebSocket();

// Labels and electrons use the same rotated ellipse equation as the fixed SVG tracks.
function initializeAtomAnimation() {
  const visual = document.querySelector(".iot-visual");
  if (!visual) return;
  const reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)");
  const orbits = [...visual.querySelectorAll(".atom-orbit")].map((group) => {
    const track = group.querySelector("ellipse");
    return {
      label: group.querySelector(".atom-label"),
      electron: group.querySelector(".atom-electron"),
      rx: Number(track.getAttribute("rx")),
      ry: Number(track.getAttribute("ry")),
      tilt: Number(track.dataset.angle) * Math.PI / 180,
      period: Number(group.dataset.period) * 1000,
      phase: Number(group.dataset.phase),
      direction: Number(group.dataset.direction)
    };
  });
  let frame = 0;
  let elapsed = 0;
  let previousTime = null;
  let visible = true;
  function place(element, orbit, angle) {
    const x = orbit.rx * Math.cos(angle);
    const y = orbit.ry * Math.sin(angle);
    const px = 210 + x * Math.cos(orbit.tilt) - y * Math.sin(orbit.tilt);
    const py = 170 + x * Math.sin(orbit.tilt) + y * Math.cos(orbit.tilt);
    // Translation only keeps every label horizontally readable.
    element.setAttribute("transform", `translate(${px} ${py})`);
  }
  function render() {
    orbits.forEach((orbit) => {
      const angle = orbit.phase + elapsed / orbit.period * Math.PI * 2 * orbit.direction;
      place(orbit.label, orbit, angle);
      place(orbit.electron, orbit, angle + Math.PI);
    });
  }
  function animate(time) {
    if (previousTime !== null) elapsed += time - previousTime;
    previousTime = time;
    render();
    frame = requestAnimationFrame(animate);
  }
  function refreshMotion() {
    cancelAnimationFrame(frame);
    previousTime = null;
    render();
    if (!reducedMotion.matches && !document.hidden && visible) {
      frame = requestAnimationFrame(animate);
    }
  }
  reducedMotion.addEventListener("change", refreshMotion);
  document.addEventListener("visibilitychange", refreshMotion);
  new IntersectionObserver(([entry]) => {
    visible = entry.isIntersecting;
    refreshMotion();
  }).observe(visual);
  refreshMotion();
}

initializeAtomAnimation();
