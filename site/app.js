import { parquetReadObjects } from "https://cdn.jsdelivr.net/npm/hyparquet@1.17.1/+esm";
import { compressors } from "https://cdn.jsdelivr.net/npm/hyparquet-compressors@1.1.1/+esm";

const HELSINKI_TZ = "Europe/Helsinki";
const STALE_THRESHOLD_MS = 2 * 60 * 60 * 1000;

const state = {
  manifest: null,
  latest: null,
  activeRange: "72h",
  showThresholds: true,
  parquetCache: new Map(), // year -> normalized row[]
  charts: {},
};

// ---------------------------------------------------------------------------
// Formatting Helpers
// ---------------------------------------------------------------------------
function formatHelsinkiDateTime(dateInput) {
  if (!dateInput) return "—";
  const d = dateInput instanceof Date ? dateInput : new Date(dateInput);
  if (Number.isNaN(d.getTime())) return "—";
  return new Intl.DateTimeFormat("fi-FI", {
    timeZone: HELSINKI_TZ,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  }).format(d);
}

function formatAxisLabel(dateObj, spanDays) {
  if (spanDays <= 4) {
    return new Intl.DateTimeFormat("en-GB", {
      timeZone: HELSINKI_TZ,
      month: "short",
      day: "numeric",
      hour: "2-digit",
      minute: "2-digit",
      hour12: false,
    }).format(dateObj);
  }
  return new Intl.DateTimeFormat("en-GB", {
    timeZone: HELSINKI_TZ,
    month: "short",
    day: "numeric",
  }).format(dateObj);
}

function fmtNum(val, decimals = 1, unit = "") {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return "—";
  return `${Number(val).toFixed(decimals)}${unit}`;
}

function degToCompass(deg) {
  if (deg === null || deg === undefined || Number.isNaN(Number(deg))) return "Calm";
  const dirs = ["N", "NE", "E", "SE", "S", "SW", "W", "NW"];
  const idx = Math.round((((Number(deg) % 360) + 360) % 360) / 45) % 8;
  return `${dirs[idx]} ${Math.round(Number(deg))}°`;
}

function formatBytes(bytes) {
  if (!Number.isFinite(bytes)) return "";
  if (bytes < 1024) return `${bytes} B`;
  return `${(bytes / 1024).toFixed(1)} KB`;
}

function showError(msg) {
  const el = document.getElementById("error-banner");
  el.textContent = msg;
  el.classList.remove("hidden");
}

function clearError() {
  const el = document.getElementById("error-banner");
  el.textContent = "";
  el.classList.add("hidden");
}

// ---------------------------------------------------------------------------
// Chart.js Horizontal Reference Line Plugin
// ---------------------------------------------------------------------------
const referenceLinesPlugin = {
  id: "referenceLines",
  afterDatasetsDraw(chart, _args, pluginOptions) {
    if (!pluginOptions || !Array.isArray(pluginOptions.lines) || !pluginOptions.enabled) {
      return;
    }
    const { ctx, chartArea, scales } = chart;
    if (!chartArea) return;

    ctx.save();
    for (const line of pluginOptions.lines) {
      const scale = scales[line.scaleId || "y"];
      if (!scale) continue;
      const yPos = scale.getPixelForValue(line.value);
      if (yPos < chartArea.top || yPos > chartArea.bottom) continue;

      ctx.beginPath();
      ctx.setLineDash([6, 4]);
      ctx.lineWidth = 1.4;
      ctx.strokeStyle = line.color || "#64748b";
      ctx.moveTo(chartArea.left, yPos);
      ctx.lineTo(chartArea.right, yPos);
      ctx.stroke();

      if (line.label) {
        ctx.setLineDash([]);
        ctx.font = "600 11px system-ui, sans-serif";
        ctx.fillStyle = line.color || "#475569";
        ctx.textAlign = "right";
        ctx.fillText(line.label, chartArea.right - 6, yPos - 4);
      }
    }
    ctx.restore();
  },
};

// ---------------------------------------------------------------------------
// Data Loading (JSON + Lazy Zstd Parquet via hyparquet)
// ---------------------------------------------------------------------------
function normalizeRow(raw) {
  const ts = raw.timestamp_utc instanceof Date
    ? raw.timestamp_utc
    : new Date(typeof raw.timestamp_utc === "bigint" ? Number(raw.timestamp_utc) : raw.timestamp_utc);

  const num = (v) => (v === null || v === undefined || Number.isNaN(Number(v)) ? null : Number(v));
  return {
    timestamp_utc: ts,
    temp_c: num(raw.temp_c),
    humidity_pct: num(raw.humidity_pct),
    rain_mm: num(raw.rain_mm),
    wind_ms: num(raw.wind_ms),
    gust_ms: num(raw.gust_ms),
    wind_angle_deg: num(raw.wind_angle_deg),
    gust_angle_deg: num(raw.gust_angle_deg),
    pressure_hpa: num(raw.pressure_hpa),
  };
}

async function loadYearParquet(year) {
  if (state.parquetCache.has(year)) {
    return state.parquetCache.get(year);
  }
  const fileEntry = (state.manifest?.files || []).find((f) => f.year === year);
  if (!fileEntry) {
    return [];
  }
  const resp = await fetch(`./data/${fileEntry.path}`);
  if (!resp.ok) {
    throw new Error(`Failed to fetch ${fileEntry.path} (HTTP ${resp.status})`);
  }
  const arrayBuffer = await resp.arrayBuffer();
  const rawRows = await parquetReadObjects({
    file: arrayBuffer,
    compressors,
  });
  const rows = rawRows
    .map(normalizeRow)
    .filter((r) => !Number.isNaN(r.timestamp_utc.getTime()))
    .sort((a, b) => a.timestamp_utc - b.timestamp_utc);

  state.parquetCache.set(year, rows);
  return rows;
}

async function getRowsForRange(rangeKey) {
  if (rangeKey === "72h") {
    return (state.latest?.recent_72h || []).map(normalizeRow);
  }

  const years = (state.manifest?.files || []).map((f) => f.year).sort((a, b) => a - b);
  if (years.length === 0) {
    return (state.latest?.recent_72h || []).map(normalizeRow);
  }

  const latestYear = years[years.length - 1];

  if (rangeKey === "30d") {
    const latestRows = await loadYearParquet(latestYear);
    let combined = latestRows;
    const anchorMs = latestRows.length
      ? latestRows[latestRows.length - 1].timestamp_utc.getTime()
      : Date.now();
    const cutoffMs = anchorMs - 30 * 24 * 60 * 60 * 1000;

    // If cutoff falls in previous year and we have that year's file, prepend it
    const cutoffYear = new Date(cutoffMs).getUTCFullYear();
    if (cutoffYear < latestYear && years.includes(cutoffYear)) {
      const prevRows = await loadYearParquet(cutoffYear);
      combined = prevRows.concat(latestRows);
    }
    return combined.filter((r) => r.timestamp_utc.getTime() >= cutoffMs);
  }

  if (rangeKey === "current-year") {
    return loadYearParquet(latestYear);
  }

  const parsedYear = Number.parseInt(rangeKey, 10);
  if (!Number.isNaN(parsedYear)) {
    return loadYearParquet(parsedYear);
  }
  return [];
}

// ---------------------------------------------------------------------------
// Rendering KPI Cards, Downloads & Range Buttons
// ---------------------------------------------------------------------------
function renderHeaderAndKpis(latest) {
  const updatedStr = latest?.current?.time_utc || latest?.updated_utc;
  const updatedDate = updatedStr ? new Date(updatedStr) : null;
  document.getElementById("last-updated-time").textContent = updatedDate
    ? `${formatHelsinkiDateTime(updatedDate)} EET/EEST`
    : "Unavailable";

  const staleBadge = document.getElementById("stale-badge");
  if (updatedDate && Date.now() - updatedDate.getTime() > STALE_THRESHOLD_MS) {
    staleBadge.classList.remove("hidden");
  } else {
    staleBadge.classList.add("hidden");
  }

  const cur = latest?.current || {};
  document.getElementById("kpi-temp").textContent = fmtNum(cur.temp_c, 1, " °C");
  document.getElementById("kpi-humidity").textContent = fmtNum(cur.humidity_pct, 0, " %");
  document.getElementById("kpi-rain-24h").textContent = fmtNum(cur.rain_24h_mm, 1, " mm");
  document.getElementById("kpi-rain-sub").textContent =
    `1h: ${fmtNum(cur.rain_60min_mm, 1, " mm")} · Live: ${fmtNum(cur.rain_live_mm, 1, " mm")}`;

  document.getElementById("kpi-wind").textContent = fmtNum(cur.wind_ms, 1, " m/s");
  document.getElementById("kpi-wind-sub").textContent =
    `Gust: ${fmtNum(cur.gust_ms, 1, " m/s")} · Dir: ${degToCompass(cur.wind_angle_deg)}`;

  const arrowEl = document.getElementById("kpi-wind-arrow");
  if (cur.wind_angle_deg !== null && cur.wind_angle_deg !== undefined) {
    arrowEl.style.transform = `rotate(${Number(cur.wind_angle_deg)}deg)`;
    arrowEl.classList.remove("hidden");
  } else {
    arrowEl.classList.add("hidden");
  }

  document.getElementById("kpi-pressure").textContent = fmtNum(cur.pressure_hpa, 1, " hPa");

  // Outdoor module batteries
  const batRow = document.getElementById("battery-row");
  batRow.innerHTML = "";
  const batteries = cur.battery_percent || {};
  for (const [label, key] of [
    ["Outdoor", "outdoor"],
    ["Rain", "rain"],
    ["Wind", "wind"],
  ]) {
    const pct = batteries[key];
    if (pct === null || pct === undefined) continue;
    const pill = document.createElement("span");
    pill.className = `battery-pill${pct <= 20 ? " low" : ""}`;
    pill.textContent = `${label} batt: ${pct}%`;
    batRow.appendChild(pill);
  }
}

function renderRangeButtons(manifest) {
  const container = document.getElementById("range-buttons");
  // Remove any previously injected year buttons
  container.querySelectorAll("[data-year-btn]").forEach((btn) => btn.remove());

  const files = [...(manifest?.files || [])].sort((a, b) => a.year - b.year);
  for (const f of files) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "range-btn";
    btn.dataset.range = String(f.year);
    btn.dataset.yearBtn = "true";
    btn.textContent = String(f.year);
    container.appendChild(btn);
  }
}

function renderDownloadsAndSnippet(manifest) {
  const list = document.getElementById("download-list");
  list.innerHTML = "";

  const baseUrl = new URL("./data/", window.location.href).href;
  const files = [...(manifest?.files || [])].sort((a, b) => b.year - a.year);

  for (const f of files) {
    const li = document.createElement("li");
    li.innerHTML = `
      <a href="./data/${f.path}" download>${f.path}</a>
      <span class="file-meta">${f.rows.toLocaleString()} rows · ${formatBytes(f.bytes)}</span>
    `;
    list.appendChild(li);
  }

  for (const jsonName of ["latest.json", "manifest.json"]) {
    const li = document.createElement("li");
    li.innerHTML = `
      <a href="./data/${jsonName}" target="_blank" rel="noopener">${jsonName}</a>
      <span class="file-meta">JSON metadata / snapshot</span>
    `;
    list.appendChild(li);
  }

  const latestFile = files[0]?.path || "hourly_2026.parquet";
  const snippet = `import pandas as pd\ndf = pd.read_parquet("${baseUrl}${latestFile}")\nprint(df.tail())`;
  document.getElementById("python-snippet").textContent = snippet;
}

// ---------------------------------------------------------------------------
// Chart Rendering
// ---------------------------------------------------------------------------
function downsampleForDisplay(rows, maxPoints = 1500) {
  if (rows.length <= maxPoints) return rows;
  const step = Math.ceil(rows.length / maxPoints);
  return rows.filter((_, idx) => idx % step === 0 || idx === rows.length - 1);
}

function destroyCharts() {
  for (const chart of Object.values(state.charts)) {
    if (chart) chart.destroy();
  }
  state.charts = {};
}

function renderCharts(rows) {
  destroyCharts();
  if (!window.Chart) {
    showError("Chart.js failed to load from CDN.");
    return;
  }
  if (!rows.length) {
    document.getElementById("range-meta").textContent = "No hourly observations in selected range.";
    return;
  }

  // Compute cumulative rainfall across ALL rows in the selected range before downsampling
  let cumRain = 0;
  const enriched = rows.map((r) => {
    if (r.rain_mm !== null && Number.isFinite(r.rain_mm)) {
      cumRain += r.rain_mm;
    }
    return { ...r, cum_rain_mm: Number(cumRain.toFixed(2)) };
  });

  const displayRows = downsampleForDisplay(enriched, 1500);
  const spanDays =
    (displayRows[displayRows.length - 1].timestamp_utc - displayRows[0].timestamp_utc) /
    (24 * 60 * 60 * 1000);
  const labels = displayRows.map((r) => formatAxisLabel(r.timestamp_utc, spanDays));

  const commonOptions = {
    responsive: true,
    maintainAspectRatio: false,
    animation: false,
    interaction: { mode: "index", intersect: false },
    plugins: {
      legend: { position: "top", labels: { boxWidth: 12, font: { size: 11 } } },
    },
    scales: {
      x: {
        ticks: { maxTicksLimit: 8, maxRotation: 0, font: { size: 11 } },
        grid: { display: false },
      },
    },
  };

  // 1. Temperature & Humidity
  state.charts.tempHumidity = new window.Chart(
    document.getElementById("chart-temp-humidity"),
    {
      type: "line",
      data: {
        labels,
        datasets: [
          {
            label: "Temperature (°C)",
            data: displayRows.map((r) => r.temp_c),
            borderColor: "#dc2626",
            backgroundColor: "rgba(220, 38, 38, 0.08)",
            borderWidth: 1.8,
            pointRadius: 0,
            tension: 0.2,
            yAxisID: "y",
          },
          {
            label: "Humidity (%)",
            data: displayRows.map((r) => r.humidity_pct),
            borderColor: "#2563eb",
            backgroundColor: "rgba(37, 99, 235, 0.06)",
            borderWidth: 1.3,
            pointRadius: 0,
            tension: 0.2,
            yAxisID: "y1",
          },
        ],
      },
      options: {
        ...commonOptions,
        plugins: {
          ...commonOptions.plugins,
          referenceLines: {
            enabled: state.showThresholds,
            lines: [
              { value: 5, scaleId: "y", color: "#15803d", label: "+5 °C growing" },
              { value: 0, scaleId: "y", color: "#0284c7", label: "0 °C frost" },
            ],
          },
        },
        scales: {
          x: commonOptions.scales.x,
          y: {
            type: "linear",
            position: "left",
            title: { display: true, text: "°C" },
          },
          y1: {
            type: "linear",
            position: "right",
            min: 0,
            max: 100,
            grid: { drawOnChartArea: false },
            title: { display: true, text: "% RH" },
          },
        },
      },
      plugins: [referenceLinesPlugin],
    }
  );

  // 2. Hourly & Cumulative Rainfall
  state.charts.rain = new window.Chart(document.getElementById("chart-rain"), {
    type: "bar",
    data: {
      labels,
      datasets: [
        {
          type: "bar",
          label: "Hourly Rain (mm)",
          data: displayRows.map((r) => r.rain_mm),
          backgroundColor: "rgba(37, 99, 235, 0.55)",
          borderColor: "#2563eb",
          borderWidth: 1,
          yAxisID: "y",
        },
        {
          type: "line",
          label: "Cumulative Rain (mm)",
          data: displayRows.map((r) => r.cum_rain_mm),
          borderColor: "#0f766e",
          backgroundColor: "transparent",
          borderWidth: 1.8,
          pointRadius: 0,
          tension: 0.15,
          yAxisID: "y1",
        },
      ],
    },
    options: {
      ...commonOptions,
      scales: {
        x: commonOptions.scales.x,
        y: {
          beginAtZero: true,
          position: "left",
          title: { display: true, text: "mm / h" },
        },
        y1: {
          beginAtZero: true,
          position: "right",
          grid: { drawOnChartArea: false },
          title: { display: true, text: "Total mm" },
        },
      },
    },
  });

  // 3. Wind Speed & Gusts
  state.charts.wind = new window.Chart(document.getElementById("chart-wind"), {
    type: "line",
    data: {
      labels,
      datasets: [
        {
          label: "Wind Mean (m/s)",
          data: displayRows.map((r) => r.wind_ms),
          borderColor: "#1d6f42",
          backgroundColor: "rgba(29, 111, 66, 0.1)",
          borderWidth: 1.8,
          pointRadius: 0,
          tension: 0.2,
        },
        {
          label: "Gust Max (m/s)",
          data: displayRows.map((r) => r.gust_ms),
          borderColor: "#d97706",
          backgroundColor: "transparent",
          borderWidth: 1.3,
          borderDash: [4, 3],
          pointRadius: 0,
          tension: 0.2,
        },
      ],
    },
    options: {
      ...commonOptions,
      plugins: {
        ...commonOptions.plugins,
        referenceLines: {
          enabled: state.showThresholds,
          lines: [{ value: 3, scaleId: "y", color: "#b45309", label: "3 m/s spraying" }],
        },
      },
      scales: {
        x: commonOptions.scales.x,
        y: {
          beginAtZero: true,
          title: { display: true, text: "m/s" },
        },
      },
    },
    plugins: [referenceLinesPlugin],
  });

  // 4. Barometric Pressure
  state.charts.pressure = new window.Chart(document.getElementById("chart-pressure"), {
    type: "line",
    data: {
      labels,
      datasets: [
        {
          label: "Pressure (hPa)",
          data: displayRows.map((r) => r.pressure_hpa),
          borderColor: "#4f46e5",
          backgroundColor: "rgba(79, 70, 229, 0.08)",
          fill: true,
          borderWidth: 1.8,
          pointRadius: 0,
          tension: 0.2,
        },
      ],
    },
    options: {
      ...commonOptions,
      scales: {
        x: commonOptions.scales.x,
        y: {
          title: { display: true, text: "hPa" },
        },
      },
    },
  });

  const totalRainStr = cumRain.toFixed(1);
  document.getElementById("range-meta").textContent =
    `${rows.length.toLocaleString()} hourly rows · Total rain: ${totalRainStr} mm`;
}

// ---------------------------------------------------------------------------
// Controller & Event Wiring
// ---------------------------------------------------------------------------
async function selectRange(rangeKey) {
  state.activeRange = rangeKey;
  document.querySelectorAll("#range-buttons .range-btn").forEach((btn) => {
    btn.classList.toggle("active", btn.dataset.range === rangeKey);
  });

  const metaEl = document.getElementById("range-meta");
  metaEl.textContent = "Loading data…";
  clearError();

  try {
    const rows = await getRowsForRange(rangeKey);
    renderCharts(rows);
  } catch (err) {
    console.error("Failed to load range:", err);
    showError(`Could not load weather data for "${rangeKey}": ${err.message}`);
    metaEl.textContent = "Load failed";
  }
}

async function init() {
  document.getElementById("range-buttons").addEventListener("click", (evt) => {
    const btn = evt.target.closest(".range-btn");
    if (!btn) return;
    selectRange(btn.dataset.range);
  });

  document.getElementById("toggle-thresholds").addEventListener("change", (evt) => {
    state.showThresholds = evt.target.checked;
    selectRange(state.activeRange);
  });

  document.getElementById("copy-snippet-btn").addEventListener("click", async () => {
    const text = document.getElementById("python-snippet").textContent;
    const btn = document.getElementById("copy-snippet-btn");
    try {
      await navigator.clipboard.writeText(text);
      btn.textContent = "Copied!";
      setTimeout(() => {
        btn.textContent = "Copy snippet";
      }, 1800);
    } catch {
      btn.textContent = "Copy failed";
    }
  });

  try {
    const [manifestResp, latestResp] = await Promise.all([
      fetch("./data/manifest.json"),
      fetch("./data/latest.json"),
    ]);

    if (!latestResp.ok) {
      throw new Error(
        `latest.json not found (HTTP ${latestResp.status}). Run the GitHub Actions sync workflow to populate the data archive.`
      );
    }

    state.latest = await latestResp.json();
    if (manifestResp.ok) {
      state.manifest = await manifestResp.json();
    }

    renderHeaderAndKpis(state.latest);
    renderRangeButtons(state.manifest);
    renderDownloadsAndSnippet(state.manifest);

    // Wait briefly for deferred Chart.js script if needed
    if (!window.Chart) {
      await new Promise((resolve) => window.addEventListener("load", resolve, { once: true }));
    }

    await selectRange("72h");
  } catch (err) {
    console.error("Dashboard initialization error:", err);
    showError(err.message);
  }
}

if (document.readyState === "loading") {
  document.addEventListener("DOMContentLoaded", init);
} else {
  init();
}
