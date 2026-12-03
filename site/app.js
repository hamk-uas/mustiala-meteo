import { parquetReadObjects } from "https://cdn.jsdelivr.net/npm/hyparquet@1.17.1/+esm";
import { compressors } from "https://cdn.jsdelivr.net/npm/hyparquet-compressors@1.1.1/+esm";
import { SUPPORTED_LANGS, TRANSLATIONS, detectInitialLang } from "./i18n.js";

const HELSINKI_TZ = "Europe/Helsinki";
const STALE_THRESHOLD_MS = 2 * 60 * 60 * 1000;
const GDD_BASE_C = 5.0;

const state = {
  lang: detectInitialLang(),
  manifest: null,
  latest: null,
  latestYear: null,
  gddSummary: null,
  activeRange: "72h",
  showThresholds: true,
  parquetCache: new Map(), // year -> normalized row[]
  charts: {},
};

function t() {
  return TRANSLATIONS[state.lang] || TRANSLATIONS.en;
}

const darkModeMedia = window.matchMedia("(prefers-color-scheme: dark)");

function getChartTheme() {
  const dark = darkModeMedia.matches;
  return {
    dark,
    text: dark ? "#cbd5e1" : "#475569",
    grid: dark ? "rgba(148, 163, 184, 0.16)" : "rgba(148, 163, 184, 0.16)",
    border: dark ? "#475569" : "#cbd5e1",
    tick: dark ? "#64748b" : "#94a3b8",
    pillBg: dark ? "rgba(15, 23, 42, 0.88)" : "rgba(255, 255, 255, 0.88)",
    temp: dark ? "#f87171" : "#dc2626",
    tempFill: dark ? "rgba(248, 113, 113, 0.15)" : "rgba(220, 38, 38, 0.13)",
    tempBandBorder: dark ? "rgba(248, 113, 113, 0.35)" : "rgba(220, 38, 38, 0.28)",
    humidity: dark ? "rgba(96, 165, 250, 0.72)" : "rgba(37, 99, 235, 0.6)",
    rainBar: dark ? "rgba(96, 165, 250, 0.62)" : "rgba(37, 99, 235, 0.6)",
    rainBarBorder: dark ? "#60a5fa" : "#2563eb",
    rainCum: dark ? "#2dd4bf" : "#0f766e",
    wind: dark ? "#34d399" : "#1d6f42",
    windFill: dark ? "rgba(52, 211, 153, 0.14)" : "rgba(29, 111, 66, 0.12)",
    gust: dark ? "#fbbf24" : "#d97706",
    pressure: dark ? "#818cf8" : "#4f46e5",
    pressureFill: dark ? "rgba(129, 140, 248, 0.14)" : "rgba(79, 70, 229, 0.08)",
    gddCum: dark ? "#34d399" : "#15803d",
    gddCumFill: dark ? "rgba(52, 211, 153, 0.16)" : "rgba(21, 128, 61, 0.14)",
    gddDay: dark ? "rgba(251, 146, 60, 0.55)" : "rgba(234, 88, 12, 0.45)",
    gddDayBorder: dark ? "#fb923c" : "#ea580c",
    refGrowing: dark ? "#4ade80" : "#15803d",
    refFrost: dark ? "#38bdf8" : "#0284c7",
    refSpraying: dark ? "#fbbf24" : "#b45309",
  };
}

const helsinkiDateKeyFmt = new Intl.DateTimeFormat("sv-SE", {
  timeZone: HELSINKI_TZ,
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
});

// ---------------------------------------------------------------------------
// Formatting Helpers
// ---------------------------------------------------------------------------
function toHelsinkiDateKey(dateObj) {
  return helsinkiDateKeyFmt.format(dateObj); // YYYY-MM-DD in Europe/Helsinki
}

function formatHelsinkiDateTime(dateInput) {
  if (!dateInput) return "—";
  const d = dateInput instanceof Date ? dateInput : new Date(dateInput);
  if (Number.isNaN(d.getTime())) return "—";
  return new Intl.DateTimeFormat(t().locale, {
    timeZone: HELSINKI_TZ,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  }).format(d);
}

function formatAxisDateShort(dateObj) {
  if (state.lang === "fi") {
    return new Intl.DateTimeFormat("fi-FI", {
      timeZone: HELSINKI_TZ,
      day: "numeric",
      month: "numeric",
    }).format(dateObj);
  }
  return new Intl.DateTimeFormat(t().locale, {
    timeZone: HELSINKI_TZ,
    day: "numeric",
    month: "short",
  })
    .format(dateObj)
    .replace(/\.$/, "");
}

function formatAxisTimeShort(dateObj) {
  return new Intl.DateTimeFormat("en-GB", {
    timeZone: HELSINKI_TZ,
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
  }).format(dateObj);
}

function formatAxisLabel(dateObj, spanDays) {
  if (spanDays <= 4) {
    // Two-line tick label: [HH:mm, short date] so ticks never overlap in FI/SV/EN
    return [formatAxisTimeShort(dateObj), formatAxisDateShort(dateObj)];
  }
  return formatAxisDateShort(dateObj);
}

function formatTooltipTitle(dateObj, spanDays) {
  if (spanDays <= 4) {
    return `${formatAxisDateShort(dateObj)} ${formatAxisTimeShort(dateObj)}`;
  }
  return formatAxisDateShort(dateObj);
}

function formatDayKeyLabel(dateKey) {
  const [y, m, d] = dateKey.split("-").map(Number);
  return `${d} ${t().monthsShort[m - 1]} ${y}`;
}

function enumerateYearDateKeys(year) {
  const keys = [];
  const dt = new Date(Date.UTC(year, 0, 1));
  while (dt.getUTCFullYear() === year) {
    const m = String(dt.getUTCMonth() + 1).padStart(2, "0");
    const d = String(dt.getUTCDate()).padStart(2, "0");
    keys.push(`${year}-${m}-${d}`);
    dt.setUTCDate(dt.getUTCDate() + 1);
  }
  return keys;
}

function getMonthStartIndices(dateKeys) {
  const indices = [];
  for (let i = 0; i < dateKeys.length; i += 1) {
    if (dateKeys[i].endsWith("-01")) {
      indices.push(i);
    }
  }
  return indices;
}

function fmtNum(val, decimals = 1, unit = "") {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return "—";
  return `${Number(val).toFixed(decimals)}${unit}`;
}

function degToCompass(deg) {
  if (deg === null || deg === undefined || Number.isNaN(Number(deg))) return t().calm;
  const dirs = t().compass;
  const idx = Math.round((((Number(deg) % 360) + 360) % 360) / 45) % 8;
  return `${dirs[idx]} ${Math.round(Number(deg))}°`;
}

function fmtInt(n) {
  return Math.round(n).toLocaleString(t().locale);
}

function applyStaticTranslations() {
  const tr = t();
  document.documentElement.lang = state.lang;
  document.title = tr.pageTitle;

  document.querySelectorAll("#lang-switcher .lang-btn").forEach((btn) => {
    const isActive = btn.dataset.lang === state.lang;
    btn.classList.toggle("active", isActive);
    btn.setAttribute("aria-pressed", String(isActive));
  });

  document.getElementById("station-title").textContent = tr.stationTitle;
  document.getElementById("station-subtitle-prefix").textContent = tr.subtitlePrefix;
  document.getElementById("last-updated-label").textContent = tr.lastUpdated;
  document.getElementById("stale-badge").textContent = tr.staleBadge;

  document.getElementById("kpi-temp-label").textContent = tr.kpiTemp;
  document.getElementById("kpi-temp-sub").textContent = tr.kpiTempSub;
  document.getElementById("kpi-humidity-label").textContent = tr.kpiHumidity;
  document.getElementById("kpi-humidity-sub").textContent = tr.kpiHumiditySub;
  document.getElementById("kpi-rain-label").textContent = tr.kpiRain24h;
  document.getElementById("kpi-wind-label").textContent = tr.kpiWind;
  document.getElementById("kpi-pressure-label").textContent = tr.kpiPressure;
  document.getElementById("kpi-pressure-sub").textContent = tr.kpiPressureSub;
  if (!state.gddSummary) {
    document.getElementById("kpi-gdd-label").textContent = tr.kpiGddDefaultLabel;
    document.getElementById("kpi-gdd-sub").textContent = tr.kpiGddLoading;
  }

  document.getElementById("btn-range-72h").textContent = tr.range72h;
  document.getElementById("btn-range-30d").textContent = tr.range30d;
  document.getElementById("toggle-thresholds-text").textContent = tr.toggleThresholds;

  document.getElementById("title-temp").textContent = tr.chartTempTitle;
  document.getElementById("title-wind").textContent = tr.chartWindTitle;
  document.getElementById("title-pressure").textContent = tr.chartPressureTitle;

  document.getElementById("downloads-title").textContent = tr.downloadsTitle;
  document.getElementById("downloads-desc").innerHTML = tr.downloadsDescHtml;
  document.getElementById("snippet-title").textContent = tr.snippetTitle;
  document.getElementById("copy-snippet-btn").textContent = tr.copyBtn;

  document.getElementById("notes-title").textContent = tr.notesTitle;
  const notesList = document.getElementById("notes-list");
  notesList.innerHTML = "";
  for (const [heading, bodyHtml] of tr.notes) {
    const li = document.createElement("li");
    li.innerHTML = `<strong>${heading}</strong> ${bodyHtml}`;
    notesList.appendChild(li);
  }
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
        const padX = 5;
        const padY = 2;
        const textW = ctx.measureText(line.label).width;
        const boxW = textW + padX * 2;
        const boxH = 16;
        const boxX = chartArea.right - boxW - 6;
        const boxY = Math.max(chartArea.top + 2, yPos - boxH - 2);

        ctx.fillStyle = getChartTheme().pillBg;
        ctx.beginPath();
        if (typeof ctx.roundRect === "function") {
          ctx.roundRect(boxX, boxY, boxW, boxH, 4);
        } else {
          ctx.rect(boxX, boxY, boxW, boxH);
        }
        ctx.fill();

        ctx.fillStyle = line.color || "#475569";
        ctx.textAlign = "right";
        ctx.textBaseline = "middle";
        ctx.fillText(line.label, boxX + boxW - padX, boxY + boxH / 2 + padY * 0.1);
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
  const tr = t();
  const updatedStr = latest?.current?.time_utc || latest?.updated_utc;
  const updatedDate = updatedStr ? new Date(updatedStr) : null;
  document.getElementById("last-updated-time").textContent = updatedDate
    ? `${formatHelsinkiDateTime(updatedDate)} EET/EEST`
    : tr.unavailable;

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
  document.getElementById("kpi-rain-sub").textContent = tr.kpiRainSub(
    fmtNum(cur.rain_60min_mm, 1, " mm"),
    fmtNum(cur.rain_live_mm, 1, " mm")
  );

  document.getElementById("kpi-wind").textContent = fmtNum(cur.wind_ms, 1, " m/s");
  document.getElementById("kpi-wind-sub").textContent = tr.kpiWindSub(
    fmtNum(cur.gust_ms, 1, " m/s"),
    degToCompass(cur.wind_angle_deg)
  );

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
    [tr.batteryOutdoor, "outdoor"],
    [tr.batteryRain, "rain"],
    [tr.batteryWind, "wind"],
  ]) {
    const pct = batteries[key];
    if (pct === null || pct === undefined) continue;
    const pill = document.createElement("span");
    pill.className = `battery-pill${pct <= 20 ? " low" : ""}`;
    pill.textContent = `${label} ${tr.batterySuffix}: ${pct}%`;
    batRow.appendChild(pill);
  }
}

function renderRangeButtons(manifest) {
  const tr = t();
  const container = document.getElementById("range-buttons");
  container.querySelectorAll("[data-year-btn]").forEach((btn) => btn.remove());

  const files = [...(manifest?.files || [])].sort((a, b) => a.year - b.year);
  state.latestYear = files.length ? files[files.length - 1].year : null;

  for (const f of files) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "range-btn";
    btn.dataset.range = String(f.year);
    btn.dataset.yearBtn = "true";
    btn.textContent = f.year === state.latestYear ? tr.yearYtd(f.year) : String(f.year);
    if (state.activeRange === String(f.year)) {
      btn.classList.add("active");
    }
    container.appendChild(btn);
  }
}

function renderGddKpi(gddSummary) {
  if (!gddSummary) return;
  state.gddSummary = gddSummary;
  const tr = t();
  document.getElementById("kpi-gdd-label").textContent = tr.kpiGddLabel(gddSummary.year);
  document.getElementById("kpi-gdd").textContent = `${fmtInt(gddSummary.cumulative_gdd)} °Cd`;
  document.getElementById("kpi-gdd-sub").textContent = tr.kpiGddSub(
    gddSummary.base_c,
    gddSummary.growing_days
  );
}

// ---------------------------------------------------------------------------
// Daily & Fixed-Range Aggregation (GDD, Rain, Min/Max Temp, Full-Year Grid)
// ---------------------------------------------------------------------------
function aggregateDailyForYear(rows, year) {
  const byDay = new Map();
  for (const r of rows) {
    const key = toHelsinkiDateKey(r.timestamp_utc);
    if (!key.startsWith(`${year}-`)) continue;
    let bucket = byDay.get(key);
    if (!bucket) {
      bucket = {
        dateKey: key,
        tempSum: 0,
        tempCount: 0,
        tempMin: Infinity,
        tempMax: -Infinity,
        humSum: 0,
        humCount: 0,
        rainSum: 0,
        rainCount: 0,
        windSum: 0,
        windCount: 0,
        gustMax: -Infinity,
        presSum: 0,
        presCount: 0,
      };
      byDay.set(key, bucket);
    }
    if (r.temp_c !== null) {
      bucket.tempSum += r.temp_c;
      bucket.tempCount += 1;
      if (r.temp_c < bucket.tempMin) bucket.tempMin = r.temp_c;
      if (r.temp_c > bucket.tempMax) bucket.tempMax = r.temp_c;
    }
    if (r.humidity_pct !== null) {
      bucket.humSum += r.humidity_pct;
      bucket.humCount += 1;
    }
    if (r.rain_mm !== null) {
      bucket.rainSum += r.rain_mm;
      bucket.rainCount += 1;
    }
    if (r.wind_ms !== null) {
      bucket.windSum += r.wind_ms;
      bucket.windCount += 1;
    }
    if (r.gust_ms !== null && r.gust_ms > bucket.gustMax) {
      bucket.gustMax = r.gust_ms;
    }
    if (r.pressure_hpa !== null) {
      bucket.presSum += r.pressure_hpa;
      bucket.presCount += 1;
    }
  }

  const allKeys = enumerateYearDateKeys(year);
  let cumRain = 0;
  let cumGdd = 0;
  let growingDays = 0;
  let daysWithData = 0;
  let lastDataKey = null;
  const daily = [];

  for (const key of allKeys) {
    const b = byDay.get(key);
    if (!b) {
      daily.push({
        dateKey: key,
        label: formatDayKeyLabel(key),
        temp_mean: null,
        temp_min: null,
        temp_max: null,
        humidity_mean: null,
        rain_day: null,
        cum_rain: null,
        wind_mean: null,
        gust_max: null,
        pressure_mean: null,
        gdd_day: null,
        cum_gdd: null,
      });
      continue;
    }

    daysWithData += 1;
    lastDataKey = key;
    const tempMean = b.tempCount ? b.tempSum / b.tempCount : null;
    const dailyGdd = tempMean !== null ? Math.max(0, tempMean - GDD_BASE_C) : 0;
    if (dailyGdd > 0) growingDays += 1;
    cumGdd += dailyGdd;
    if (b.rainCount) cumRain += b.rainSum;

    daily.push({
      dateKey: key,
      label: formatDayKeyLabel(key),
      temp_mean: tempMean !== null ? Number(tempMean.toFixed(2)) : null,
      temp_min: b.tempCount ? Number(b.tempMin.toFixed(2)) : null,
      temp_max: b.tempCount ? Number(b.tempMax.toFixed(2)) : null,
      humidity_mean: b.humCount ? Number((b.humSum / b.humCount).toFixed(1)) : null,
      rain_day: b.rainCount ? Number(b.rainSum.toFixed(2)) : 0,
      cum_rain: Number(cumRain.toFixed(2)),
      wind_mean: b.windCount ? Number((b.windSum / b.windCount).toFixed(2)) : null,
      gust_max: Number.isFinite(b.gustMax) ? Number(b.gustMax.toFixed(2)) : null,
      pressure_mean: b.presCount ? Number((b.presSum / b.presCount).toFixed(1)) : null,
      gdd_day: Number(dailyGdd.toFixed(2)),
      cum_gdd: Number(cumGdd.toFixed(1)),
    });
  }

  return {
    daily,
    dateKeys: allKeys,
    daysWithData,
    lastDataKey,
    totalRain: Number(cumRain.toFixed(1)),
    totalGdd: Number(cumGdd.toFixed(1)),
    growingDays,
  };
}

function buildFixedHourlyGrid(rows, totalHours) {
  const endAnchor = rows.length
    ? rows[rows.length - 1].timestamp_utc.getTime()
    : Date.now();
  const endHourMs = Math.floor(endAnchor / 3600000) * 3600000;
  const startHourMs = endHourMs - (totalHours - 1) * 3600000;

  const byHour = new Map();
  for (const r of rows) {
    const hMs = Math.floor(r.timestamp_utc.getTime() / 3600000) * 3600000;
    byHour.set(hMs, r);
  }

  let cumRain = 0;
  const grid = [];
  for (let hMs = startHourMs; hMs <= endHourMs; hMs += 3600000) {
    const r = byHour.get(hMs);
    const ts = new Date(hMs);
    if (!r) {
      grid.push({
        timestamp_utc: ts,
        temp_c: null,
        humidity_pct: null,
        rain_mm: null,
        cum_rain_mm: null,
        wind_ms: null,
        gust_ms: null,
        pressure_hpa: null,
      });
      continue;
    }
    if (r.rain_mm !== null && Number.isFinite(r.rain_mm)) {
      cumRain += r.rain_mm;
    }
    grid.push({
      ...r,
      timestamp_utc: ts,
      cum_rain_mm: Number(cumRain.toFixed(2)),
    });
  }
  return { grid, totalRain: Number(cumRain.toFixed(1)), startHourMs, endHourMs };
}

function buildFixedRain6hGrid(rows, startHourMs, endHourMs) {
  const bucketMs = 6 * 3600000;
  const startB = Math.floor(startHourMs / bucketMs) * bucketMs;
  const endB = Math.floor(endHourMs / bucketMs) * bucketMs;

  const byBucket = new Map();
  for (const r of rows) {
    const ms = r.timestamp_utc.getTime();
    if (ms < startB || ms > endB + bucketMs) continue;
    const bMs = Math.floor(ms / bucketMs) * bucketMs;
    const cur = byBucket.get(bMs) || { rain: 0, hasData: false };
    if (r.rain_mm !== null && Number.isFinite(r.rain_mm)) {
      cur.rain += r.rain_mm;
      cur.hasData = true;
    }
    byBucket.set(bMs, cur);
  }

  let cumRain = 0;
  const out = [];
  for (let bMs = startB; bMs <= endB; bMs += bucketMs) {
    const entry = byBucket.get(bMs);
    const label = formatAxisLabel(new Date(bMs), 10);
    if (!entry || !entry.hasData) {
      out.push({ label, rain: null, cumRain: null });
      continue;
    }
    cumRain += entry.rain;
    out.push({
      label,
      rain: Number(entry.rain.toFixed(2)),
      cumRain: Number(cumRain.toFixed(2)),
    });
  }
  return out;
}

function summarizeYearGdd(year, rows) {
  const agg = aggregateDailyForYear(rows, year);
  return {
    year,
    base_c: GDD_BASE_C,
    cumulative_gdd: agg.totalGdd,
    growing_days: agg.growingDays,
    days_with_data: agg.daysWithData,
    last_date: agg.lastDataKey,
  };
}

function renderDownloadsAndSnippet(manifest) {
  const tr = t();
  const list = document.getElementById("download-list");
  list.innerHTML = "";

  const baseUrl = new URL("./data/", window.location.href).href;
  const files = [...(manifest?.files || [])].sort((a, b) => b.year - a.year);

  for (const f of files) {
    const li = document.createElement("li");
    li.innerHTML = `
      <a href="./data/${f.path}" download>${f.path}</a>
      <span class="file-meta">${f.rows.toLocaleString(tr.locale)} ${tr.rowsLabel} · ${formatBytes(f.bytes)}</span>
    `;
    list.appendChild(li);
  }

  for (const jsonName of ["latest.json", "manifest.json"]) {
    const li = document.createElement("li");
    li.innerHTML = `
      <a href="./data/${jsonName}" target="_blank" rel="noopener">${jsonName}</a>
      <span class="file-meta">${tr.jsonMetaLabel}</span>
    `;
    list.appendChild(li);
  }

  const defaultSvgByLang = {
    en: "gdd_current.svg",
    fi: "gdd_current_fi.svg",
    sv: "gdd_current_sv.svg",
  };
  const gddSvgPath =
    manifest?.gdd_svg_by_lang?.[state.lang] ||
    defaultSvgByLang[state.lang] ||
    manifest?.gdd_svg ||
    "gdd_current.svg";
  const svgLi = document.createElement("li");
  svgLi.innerHTML = `
    <a href="./data/${gddSvgPath}" target="_blank" rel="noopener">${gddSvgPath}</a>
    <span class="file-meta">${tr.gddSvgLabel}</span>
  `;
  list.appendChild(svgLi);

  const latestFile = files[0]?.path || "hourly_2026.parquet";
  const snippet = `import pandas as pd\ndf = pd.read_parquet("${baseUrl}${latestFile}")\nprint(df.tail())`;
  document.getElementById("python-snippet").textContent = snippet;
}

// ---------------------------------------------------------------------------
// Chart Rendering
// ---------------------------------------------------------------------------
function destroyCharts() {
  for (const chart of Object.values(state.charts)) {
    if (chart) chart.destroy();
  }
  state.charts = {};
}

function makeCommonOptions(xScaleOptions = {}) {
  const th = getChartTheme();
  const { grid: xGridOverride, ticks: xTicksOverride, ...xRest } = xScaleOptions;
  return {
    responsive: true,
    maintainAspectRatio: false,
    animation: false,
    spanGaps: false,
    interaction: { mode: "index", intersect: false },
    plugins: {
      legend: {
        position: "top",
        labels: {
          color: th.text,
          boxWidth: 12,
          usePointStyle: true,
          font: { size: 11 },
        },
      },
      tooltip: {
        callbacks: {
          title(items) {
            const lbl = items[0]?.label;
            if (Array.isArray(lbl)) return lbl.join(" · ");
            return lbl || "";
          },
        },
      },
    },
    scales: {
      x: {
        border: { display: true, color: th.border },
        grid: {
          display: true,
          offset: false,
          drawOnChartArea: true,
          drawTicks: true,
          tickLength: 6,
          tickColor: th.tick,
          color: th.grid,
          ...xGridOverride,
        },
        ticks: {
          color: th.text,
          maxTicksLimit: 7,
          autoSkipPadding: 14,
          maxRotation: 0,
          autoSkip: true,
          font: { size: 11 },
          ...xTicksOverride,
        },
        ...xRest,
      },
    },
  };
}

function makeYAxisOptions(titleText, extra = {}) {
  const th = getChartTheme();
  return {
    border: { display: false },
    grid: { color: th.grid },
    ticks: { color: th.text, font: { size: 11 } },
    title: { display: true, text: titleText, color: th.text },
    ...extra,
  };
}

function makeYearlyXAxisOptions(dateKeys) {
  const th = getChartTheme();
  const monthStartIndices = getMonthStartIndices(dateKeys);
  const months = t().monthsShort;
  return {
    afterBuildTicks(axis) {
      axis.ticks = monthStartIndices.map((idx) => ({ value: idx }));
    },
    ticks: {
      color: th.text,
      autoSkip: false,
      maxRotation: 0,
      font: { size: 11 },
      callback(value) {
        const key = dateKeys[value];
        if (!key) return "";
        const monthIdx = Number.parseInt(key.slice(5, 7), 10) - 1;
        return months[monthIdx] || "";
      },
    },
  };
}

function renderGddChart(year, agg) {
  if (state.charts.gdd) {
    state.charts.gdd.destroy();
    delete state.charts.gdd;
  }
  if (!window.Chart || !agg.daily.length) return;

  const tr = t();
  const th = getChartTheme();
  const series = agg.daily;
  document.getElementById("title-gdd").textContent = tr.chartGddTitle(year, GDD_BASE_C);
  document.getElementById("hint-gdd").textContent = tr.hintGdd(
    fmtInt(agg.totalGdd),
    agg.growingDays
  );

  const common = makeCommonOptions(makeYearlyXAxisOptions(agg.dateKeys));
  state.charts.gdd = new window.Chart(document.getElementById("chart-gdd"), {
    type: "bar",
    data: {
      labels: series.map((d) => d.label),
      datasets: [
        {
          type: "line",
          label: tr.dsGddCum,
          data: series.map((d) => d.cum_gdd),
          borderColor: th.gddCum,
          backgroundColor: th.gddCumFill,
          fill: true,
          borderWidth: 2.2,
          pointRadius: 0,
          tension: 0.2,
          yAxisID: "y",
        },
        {
          type: "bar",
          label: tr.dsGddDaily,
          data: series.map((d) => d.gdd_day),
          backgroundColor: th.gddDay,
          borderColor: th.gddDayBorder,
          borderWidth: 0.5,
          yAxisID: "y1",
        },
      ],
    },
    options: {
      ...common,
      scales: {
        x: common.scales.x,
        y: makeYAxisOptions(tr.axisGddCum, { beginAtZero: true, position: "left" }),
        y1: makeYAxisOptions(tr.axisGddDaily, {
          beginAtZero: true,
          position: "right",
          grid: { drawOnChartArea: false },
        }),
      },
    },
  });
}

function renderCharts(rows, rangeKey) {
  destroyCharts();
  const tr = t();
  const th = getChartTheme();
  if (!window.Chart) {
    showError(tr.errChartJs);
    return;
  }
  if (!rows.length) {
    document.getElementById("range-meta").textContent = tr.noRows;
    return;
  }

  const isYearly = rangeKey !== "72h" && rangeKey !== "30d";
  const is30d = rangeKey === "30d";

  if (isYearly) {
    const yearNum = Number(rangeKey);
    const agg = aggregateDailyForYear(rows, yearNum);
    const series = agg.daily;
    const labels = series.map((d) => d.label);
    const common = makeCommonOptions(makeYearlyXAxisOptions(agg.dateKeys));

    document.getElementById("hint-temp").textContent = tr.hintTempDaily;
    document.getElementById("title-rain").textContent = tr.chartRainDailyTitle;
    document.getElementById("hint-rain").textContent = tr.hintRainDaily;
    document.getElementById("hint-wind").textContent = tr.hintWindDaily;
    document.getElementById("hint-pressure").textContent = tr.hintPressureDaily;

    // 1. Temperature (Daily Mean + Min–Max Band) & Daily Mean Humidity
    state.charts.tempHumidity = new window.Chart(
      document.getElementById("chart-temp-humidity"),
      {
        type: "line",
        data: {
          labels,
          datasets: [
            {
              label: tr.dsTempMax,
              data: series.map((d) => d.temp_max),
              borderColor: th.tempBandBorder,
              backgroundColor: th.tempFill,
              borderWidth: 0.8,
              pointRadius: 0,
              fill: "+1",
              tension: 0.2,
              yAxisID: "y",
            },
            {
              label: tr.dsTempMin,
              data: series.map((d) => d.temp_min),
              borderColor: th.tempBandBorder,
              backgroundColor: "transparent",
              borderWidth: 0.8,
              pointRadius: 0,
              fill: false,
              tension: 0.2,
              yAxisID: "y",
            },
            {
              label: tr.dsTempMean,
              data: series.map((d) => d.temp_mean),
              borderColor: th.temp,
              backgroundColor: "transparent",
              borderWidth: 2,
              pointRadius: 0,
              tension: 0.2,
              yAxisID: "y",
            },
            {
              label: tr.dsHumidityMean,
              data: series.map((d) => d.humidity_mean),
              borderColor: th.humidity,
              backgroundColor: "transparent",
              borderWidth: 1.2,
              pointRadius: 0,
              tension: 0.2,
              yAxisID: "y1",
            },
          ],
        },
        options: {
          ...common,
          plugins: {
            ...common.plugins,
            referenceLines: {
              enabled: state.showThresholds,
              lines: [
                { value: 5, scaleId: "y", color: th.refGrowing, label: tr.refGrowing },
                { value: 0, scaleId: "y", color: th.refFrost, label: tr.refFrost },
              ],
            },
          },
          scales: {
            x: common.scales.x,
            y: makeYAxisOptions("°C", { type: "linear", position: "left" }),
            y1: makeYAxisOptions("% RH", {
              type: "linear",
              position: "right",
              min: 0,
              max: 100,
              grid: { drawOnChartArea: false },
            }),
          },
        },
        plugins: [referenceLinesPlugin],
      }
    );

    // 2. Daily Total & Cumulative Rainfall
    state.charts.rain = new window.Chart(document.getElementById("chart-rain"), {
      type: "bar",
      data: {
        labels,
        datasets: [
          {
            type: "bar",
            label: tr.dsRainDaily,
            data: series.map((d) => d.rain_day),
            backgroundColor: th.rainBar,
            borderColor: th.rainBarBorder,
            borderWidth: 0.5,
            yAxisID: "y",
          },
          {
            type: "line",
            label: tr.dsRainCum,
            data: series.map((d) => d.cum_rain),
            borderColor: th.rainCum,
            backgroundColor: "transparent",
            borderWidth: 2,
            pointRadius: 0,
            tension: 0.15,
            yAxisID: "y1",
          },
        ],
      },
      options: {
        ...common,
        scales: {
          x: common.scales.x,
          y: makeYAxisOptions(tr.axisRainDaily, { beginAtZero: true, position: "left" }),
          y1: makeYAxisOptions(tr.axisRainTotal, {
            beginAtZero: true,
            position: "right",
            grid: { drawOnChartArea: false },
          }),
        },
      },
    });

    // 3. Daily Mean Wind & Daily Max Gust
    state.charts.wind = new window.Chart(document.getElementById("chart-wind"), {
      type: "line",
      data: {
        labels,
        datasets: [
          {
            label: tr.dsWindDailyMean,
            data: series.map((d) => d.wind_mean),
            borderColor: th.wind,
            backgroundColor: th.windFill,
            fill: true,
            borderWidth: 1.8,
            pointRadius: 0,
            tension: 0.2,
          },
          {
            label: tr.dsGustDailyMax,
            data: series.map((d) => d.gust_max),
            borderColor: th.gust,
            backgroundColor: "transparent",
            borderWidth: 1.3,
            pointRadius: 0,
            tension: 0.2,
          },
        ],
      },
      options: {
        ...common,
        plugins: {
          ...common.plugins,
          referenceLines: {
            enabled: state.showThresholds,
            lines: [{ value: 3, scaleId: "y", color: th.refSpraying, label: tr.refSpraying }],
          },
        },
        scales: {
          x: common.scales.x,
          y: makeYAxisOptions("m/s", { beginAtZero: true }),
        },
      },
      plugins: [referenceLinesPlugin],
    });

    // 4. Daily Mean Pressure
    state.charts.pressure = new window.Chart(document.getElementById("chart-pressure"), {
      type: "line",
      data: {
        labels,
        datasets: [
          {
            label: tr.dsPressureDaily,
            data: series.map((d) => d.pressure_mean),
            borderColor: th.pressure,
            backgroundColor: th.pressureFill,
            fill: true,
            borderWidth: 1.8,
            pointRadius: 0,
            tension: 0.2,
          },
        ],
      },
      options: {
        ...common,
        scales: {
          x: common.scales.x,
          y: makeYAxisOptions("hPa"),
        },
      },
    });

    // 5. Cumulative GDD for selected year (full Jan–Dec aligned)
    renderGddChart(yearNum, agg);

    document.getElementById("range-meta").textContent = tr.rangeMetaYearly(
      yearNum,
      agg.daysWithData,
      rows.length.toLocaleString(tr.locale),
      agg.totalRain.toFixed(1),
      fmtInt(agg.totalGdd)
    );
    return;
  }

  // Fixed-window hourly grid for 72h (72 slots) and 30d (720 slots)
  const totalHours = is30d ? 30 * 24 : 72;
  const { grid: hourlySeries, totalRain, startHourMs, endHourMs } = buildFixedHourlyGrid(
    rows,
    totalHours
  );
  const spanDays = totalHours / 24;
  const labels = hourlySeries.map((r) => formatAxisLabel(r.timestamp_utc, spanDays));
  const common = makeCommonOptions({
    ticks: {
      color: th.text,
      maxTicksLimit: is30d ? 7 : 7,
      autoSkipPadding: 16,
      maxRotation: 0,
      autoSkip: true,
      font: { size: 11 },
    },
  });

  document.getElementById("hint-temp").textContent = tr.hintTempHourly;
  document.getElementById("title-rain").textContent = is30d
    ? tr.chartRain6hTitle
    : tr.chartRainHourlyTitle;
  document.getElementById("hint-rain").textContent = is30d
    ? tr.hintRain6h
    : tr.hintRainHourly;
  document.getElementById("hint-wind").textContent = tr.hintWindHourly;
  document.getElementById("hint-pressure").textContent = tr.hintPressureHourly;

  // 1. Temperature & Humidity
  state.charts.tempHumidity = new window.Chart(
    document.getElementById("chart-temp-humidity"),
    {
      type: "line",
      data: {
        labels,
        datasets: [
          {
            label: tr.dsTemp,
            data: hourlySeries.map((r) => r.temp_c),
            borderColor: th.temp,
            backgroundColor: th.tempFill,
            borderWidth: is30d ? 1.5 : 2,
            pointRadius: 0,
            tension: 0.2,
            yAxisID: "y",
          },
          {
            label: tr.dsHumidity,
            data: hourlySeries.map((r) => r.humidity_pct),
            borderColor: th.humidity,
            backgroundColor: "transparent",
            borderWidth: 1.2,
            pointRadius: 0,
            tension: 0.2,
            yAxisID: "y1",
          },
        ],
      },
      options: {
        ...common,
        plugins: {
          ...common.plugins,
          referenceLines: {
            enabled: state.showThresholds,
            lines: [
              { value: 5, scaleId: "y", color: th.refGrowing, label: tr.refGrowing },
              { value: 0, scaleId: "y", color: th.refFrost, label: tr.refFrost },
            ],
          },
        },
        scales: {
          x: common.scales.x,
          y: makeYAxisOptions("°C", { type: "linear", position: "left" }),
          y1: makeYAxisOptions("% RH", {
            type: "linear",
            position: "right",
            min: 0,
            max: 100,
            grid: { drawOnChartArea: false },
          }),
        },
      },
      plugins: [referenceLinesPlugin],
    }
  );

  // 2. Rainfall (Hourly for 72h, 6-hour buckets for 30d)
  const rainBuckets = is30d ? buildFixedRain6hGrid(rows, startHourMs, endHourMs) : null;
  state.charts.rain = new window.Chart(document.getElementById("chart-rain"), {
    type: "bar",
    data: {
      labels: is30d ? rainBuckets.map((b) => b.label) : labels,
      datasets: [
        {
          type: "bar",
          label: is30d ? tr.dsRain6h : tr.dsRainHourly,
          data: is30d ? rainBuckets.map((b) => b.rain) : hourlySeries.map((r) => r.rain_mm),
          backgroundColor: th.rainBar,
          borderColor: th.rainBarBorder,
          borderWidth: 0.8,
          yAxisID: "y",
        },
        {
          type: "line",
          label: tr.dsRainCum,
          data: is30d ? rainBuckets.map((b) => b.cumRain) : hourlySeries.map((r) => r.cum_rain_mm),
          borderColor: th.rainCum,
          backgroundColor: "transparent",
          borderWidth: 2,
          pointRadius: 0,
          tension: 0.15,
          yAxisID: "y1",
        },
      ],
    },
    options: {
      ...common,
      scales: {
        x: common.scales.x,
        y: makeYAxisOptions(is30d ? tr.axisRain6h : tr.axisRainHourly, {
          beginAtZero: true,
          position: "left",
        }),
        y1: makeYAxisOptions(tr.axisRainTotal, {
          beginAtZero: true,
          position: "right",
          grid: { drawOnChartArea: false },
        }),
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
          label: tr.dsWindMean,
          data: hourlySeries.map((r) => r.wind_ms),
          borderColor: th.wind,
          backgroundColor: th.windFill,
          fill: true,
          borderWidth: is30d ? 1.4 : 1.8,
          pointRadius: 0,
          tension: 0.2,
        },
        {
          label: tr.dsGustMax,
          data: hourlySeries.map((r) => r.gust_ms),
          borderColor: th.gust,
          backgroundColor: "transparent",
          borderWidth: 1.2,
          borderDash: [4, 3],
          pointRadius: 0,
          tension: 0.2,
        },
      ],
    },
    options: {
      ...common,
      plugins: {
        ...common.plugins,
        referenceLines: {
          enabled: state.showThresholds,
          lines: [{ value: 3, scaleId: "y", color: th.refSpraying, label: tr.refSpraying }],
        },
      },
      scales: {
        x: common.scales.x,
        y: makeYAxisOptions("m/s", { beginAtZero: true }),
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
          label: tr.dsPressure,
          data: hourlySeries.map((r) => r.pressure_hpa),
          borderColor: th.pressure,
          backgroundColor: th.pressureFill,
          fill: true,
          borderWidth: 1.8,
          pointRadius: 0,
          tension: 0.2,
        },
      ],
    },
    options: {
      ...common,
      scales: {
        x: common.scales.x,
        y: makeYAxisOptions("hPa"),
      },
    },
  });

  document.getElementById("range-meta").textContent = tr.rangeMetaHourly(
    rows.length.toLocaleString(tr.locale),
    totalRain.toFixed(1)
  );
}

// ---------------------------------------------------------------------------
// Controller & Event Wiring
// ---------------------------------------------------------------------------
async function ensureCurrentYearGddDisplay() {
  if (!state.latestYear) return;
  try {
    const yearRows = await loadYearParquet(state.latestYear);
    const agg = aggregateDailyForYear(yearRows, state.latestYear);
    if (!state.latest?.derived?.gdd_ytd) {
      renderGddKpi(summarizeYearGdd(state.latestYear, yearRows));
    }
    if (state.activeRange === "72h" || state.activeRange === "30d") {
      renderGddChart(state.latestYear, agg);
    }
  } catch (err) {
    console.warn("Could not load current year Parquet for GDD:", err);
  }
}

async function setLanguage(lang) {
  if (!SUPPORTED_LANGS.includes(lang)) return;
  state.lang = lang;
  try {
    localStorage.setItem("mustiala-lang", lang);
  } catch {
    // ignore storage errors
  }

  applyStaticTranslations();
  if (state.latest) {
    renderHeaderAndKpis(state.latest);
  }
  if (state.gddSummary) {
    renderGddKpi(state.gddSummary);
  }
  if (state.manifest) {
    renderRangeButtons(state.manifest);
    renderDownloadsAndSnippet(state.manifest);
  }
  if (state.latest) {
    await selectRange(state.activeRange);
  }
}

async function selectRange(rangeKey) {
  state.activeRange = rangeKey;
  document.querySelectorAll("#range-buttons .range-btn").forEach((btn) => {
    btn.classList.toggle("active", btn.dataset.range === rangeKey);
  });

  const metaEl = document.getElementById("range-meta");
  metaEl.textContent = t().loadingData;
  clearError();

  try {
    const rows = await getRowsForRange(rangeKey);
    renderCharts(rows, rangeKey);
    if (rangeKey === "72h" || rangeKey === "30d") {
      await ensureCurrentYearGddDisplay();
    }
  } catch (err) {
    console.error("Failed to load range:", err);
    showError(t().errRangeLoad(rangeKey, err.message));
    metaEl.textContent = t().loadFailed;
  }
}

async function init() {
  applyStaticTranslations();

  document.getElementById("lang-switcher").addEventListener("click", (evt) => {
    const btn = evt.target.closest(".lang-btn");
    if (!btn) return;
    setLanguage(btn.dataset.lang);
  });

  document.getElementById("range-buttons").addEventListener("click", (evt) => {
    const btn = evt.target.closest(".range-btn");
    if (!btn) return;
    selectRange(btn.dataset.range);
  });

  document.getElementById("toggle-thresholds").addEventListener("change", (evt) => {
    state.showThresholds = evt.target.checked;
    selectRange(state.activeRange);
  });

  darkModeMedia.addEventListener("change", () => {
    if (state.latest) {
      selectRange(state.activeRange);
    }
  });

  document.getElementById("copy-snippet-btn").addEventListener("click", async () => {
    const text = document.getElementById("python-snippet").textContent;
    const btn = document.getElementById("copy-snippet-btn");
    try {
      await navigator.clipboard.writeText(text);
      btn.textContent = t().copiedBtn;
      setTimeout(() => {
        btn.textContent = t().copyBtn;
      }, 1800);
    } catch {
      btn.textContent = t().copyFailedBtn;
    }
  });

  try {
    const [manifestResp, latestResp] = await Promise.all([
      fetch("./data/manifest.json"),
      fetch("./data/latest.json"),
    ]);

    if (!latestResp.ok) {
      throw new Error(t().errLatestMissing(latestResp.status));
    }

    state.latest = await latestResp.json();
    if (manifestResp.ok) {
      state.manifest = await manifestResp.json();
    }

    renderHeaderAndKpis(state.latest);
    if (state.latest?.derived?.gdd_ytd) {
      renderGddKpi(state.latest.derived.gdd_ytd);
    }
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
