/**
 * Zero-dependency, Retina/HiDPI Canvas 2D charting module for GridPulse SCADA views.
 * Exports pure scaling helpers for unit testing alongside Canvas renderers.
 */

import { formatTimeUtc } from "./state.js";

export function computeAxisBounds(values, minSpan = 1.0, padRatio = 0.12) {
  const numeric = values.filter((v) => typeof v === "number" && Number.isFinite(v));
  if (numeric.length === 0) {
    return { min: 0, max: minSpan };
  }
  let low = Math.min(...numeric);
  let high = Math.max(...numeric);
  const span = high - low;
  if (span < minSpan) {
    const mid = (low + high) / 2;
    low = mid - minSpan / 2;
    high = mid + minSpan / 2;
  } else {
    const pad = span * padRatio;
    low -= pad;
    high += pad;
  }
  return { min: low, max: high };
}

export function mapPointToCanvas(index, count, value, minVal, maxVal, rect) {
  const xFrac = count <= 1 ? 0.5 : index / (count - 1);
  const denom = maxVal - minVal || 1;
  const yFrac = (value - minVal) / denom;
  return {
    x: rect.left + xFrac * rect.width,
    y: rect.top + (1 - yFrac) * rect.height,
  };
}

function setupHiDpiCanvas(canvas) {
  const dpr = typeof window !== "undefined" ? window.devicePixelRatio || 1 : 1;
  const bounds = canvas.getBoundingClientRect();
  const width = Math.max(240, Math.floor(bounds.width || 480));
  const height = Math.max(150, Math.floor(bounds.height || 220));
  canvas.width = Math.floor(width * dpr);
  canvas.height = Math.floor(height * dpr);
  const ctx = canvas.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, width, height);
  return { ctx, width, height };
}

function drawGridAndAxes(ctx, rect, minVal, maxVal, unit, timestamps, decimals = 1) {
  const tickCount = 4;
  ctx.font = '11px "JetBrains Mono", Consolas, monospace';
  ctx.textBaseline = "middle";

  for (let i = 0; i <= tickCount; i++) {
    const frac = i / tickCount;
    const y = rect.top + frac * rect.height;
    const val = maxVal - frac * (maxVal - minVal);

    ctx.strokeStyle = "rgba(148, 163, 184, 0.12)";
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(rect.left, y);
    ctx.lineTo(rect.left + rect.width, y);
    ctx.stroke();

    ctx.fillStyle = "#94a3b8";
    ctx.textAlign = "right";
    ctx.fillText(`${val.toFixed(decimals)}${unit ? ` ${unit}` : ""}`, rect.left - 8, y);
  }

  // X-axis time labels (first, middle, last)
  if (timestamps.length > 0) {
    const idxs =
      timestamps.length === 1
        ? [0]
        : [0, Math.floor((timestamps.length - 1) / 2), timestamps.length - 1];
    ctx.fillStyle = "#64748b";
    ctx.textBaseline = "top";
    for (const idx of idxs) {
      const x =
        timestamps.length === 1
          ? rect.left + rect.width / 2
          : rect.left + (idx / (timestamps.length - 1)) * rect.width;
      ctx.textAlign = idx === 0 ? "left" : idx === timestamps.length - 1 ? "right" : "center";
      ctx.fillText(formatTimeUtc(timestamps[idx]), x, rect.top + rect.height + 8);
    }
  }
}

function drawPolyline(ctx, points, color, lineWidth = 2, fillGradient = null) {
  if (points.length === 0) return;

  if (fillGradient && points.length > 1) {
    ctx.beginPath();
    ctx.moveTo(points[0].x, points[0].y);
    for (let i = 1; i < points.length; i++) {
      ctx.lineTo(points[i].x, points[i].y);
    }
    ctx.lineTo(points[points.length - 1].x, fillGradient.bottomY);
    ctx.lineTo(points[0].x, fillGradient.bottomY);
    ctx.closePath();
    ctx.fillStyle = fillGradient.gradient;
    ctx.fill();
  }

  ctx.strokeStyle = color;
  ctx.lineWidth = lineWidth;
  ctx.lineJoin = "round";
  ctx.lineCap = "round";
  ctx.beginPath();
  ctx.moveTo(points[0].x, points[0].y);
  for (let i = 1; i < points.length; i++) {
    ctx.lineTo(points[i].x, points[i].y);
  }
  ctx.stroke();

  if (points.length === 1) {
    ctx.fillStyle = color;
    ctx.beginPath();
    ctx.arc(points[0].x, points[0].y, 3.5, 0, Math.PI * 2);
    ctx.fill();
  }
}

export function drawPowerChart(canvas, series) {
  if (!canvas) return;
  const { ctx, width, height } = setupHiDpiCanvas(canvas);
  if (!series || series.length === 0) return;

  const rect = { left: 58, top: 12, width: width - 72, height: height - 38 };
  const allVals = series.flatMap((s) => [s.total, s.wind, s.solar, s.bess]);
  const { min, max } = computeAxisBounds(allVals, 20, 0.14);
  const clampedMin = Math.min(0, min);

  drawGridAndAxes(
    ctx,
    rect,
    clampedMin,
    max,
    "MW",
    series.map((s) => s.timestamp),
    0
  );

  const mapSeries = (key) =>
    series.map((s, idx) => mapPointToCanvas(idx, series.length, s[key], clampedMin, max, rect));

  const grad = ctx.createLinearGradient(0, rect.top, 0, rect.top + rect.height);
  grad.addColorStop(0, "rgba(16, 185, 129, 0.28)");
  grad.addColorStop(1, "rgba(16, 185, 129, 0.01)");

  drawPolyline(ctx, mapSeries("bess"), "#a78bfa", 1.5);
  drawPolyline(ctx, mapSeries("solar"), "#f59e0b", 1.75);
  drawPolyline(ctx, mapSeries("wind"), "#06b6d4", 1.75);
  drawPolyline(ctx, mapSeries("total"), "#34d399", 2.4, {
    gradient: grad,
    bottomY: rect.top + rect.height,
  });
}

export function drawFrequencyChart(canvas, series) {
  if (!canvas) return;
  const { ctx, width, height } = setupHiDpiCanvas(canvas);
  if (!series || series.length === 0) return;

  const rect = { left: 62, top: 12, width: width - 76, height: height - 38 };
  const values = series.map((s) => s.value);
  const bounds = computeAxisBounds([...values, 49.4, 50.6], 1.4, 0.1);
  const minVal = Math.min(49.2, bounds.min);
  const maxVal = Math.max(50.8, bounds.max);

  // Shaded 49.5–50.5 Hz safe stability corridor
  const ySafeTop = mapPointToCanvas(0, 1, 50.5, minVal, maxVal, rect).y;
  const ySafeBot = mapPointToCanvas(0, 1, 49.5, minVal, maxVal, rect).y;
  ctx.fillStyle = "rgba(16, 185, 129, 0.11)";
  ctx.fillRect(rect.left, ySafeTop, rect.width, ySafeBot - ySafeTop);

  drawGridAndAxes(
    ctx,
    rect,
    minVal,
    maxVal,
    "Hz",
    series.map((s) => s.timestamp),
    2
  );

  // Reference lines at 50.0 Hz (nominal) and 49.5 / 50.5 Hz (limits)
  const drawRefLine = (hz, strokeStyle, dash) => {
    const y = mapPointToCanvas(0, 1, hz, minVal, maxVal, rect).y;
    ctx.save();
    ctx.strokeStyle = strokeStyle;
    ctx.lineWidth = 1;
    ctx.setLineDash(dash);
    ctx.beginPath();
    ctx.moveTo(rect.left, y);
    ctx.lineTo(rect.left + rect.width, y);
    ctx.stroke();
    ctx.restore();
  };

  drawRefLine(50.0, "rgba(16, 185, 129, 0.55)", [4, 4]);
  drawRefLine(50.5, "rgba(245, 158, 11, 0.5)", [3, 4]);
  drawRefLine(49.5, "rgba(245, 158, 11, 0.5)", [3, 4]);

  const points = series.map((s, idx) =>
    mapPointToCanvas(idx, series.length, s.value, minVal, maxVal, rect)
  );
  drawPolyline(ctx, points, "#38bdf8", 2.0);

  // Highlight any readings outside 49.5–50.5 Hz in crimson
  for (let i = 0; i < series.length; i++) {
    const val = series[i].value;
    if (val < 49.5 || val > 50.5) {
      ctx.fillStyle = "#ef4444";
      ctx.beginPath();
      ctx.arc(points[i].x, points[i].y, 3.8, 0, Math.PI * 2);
      ctx.fill();
    }
  }
}

export function drawAssetHistoryChart(canvas, telemetryRows, metricKey) {
  if (!canvas) return;
  const { ctx, width, height } = setupHiDpiCanvas(canvas);
  if (!telemetryRows || telemetryRows.length === 0) return;

  // telemetryRows arrive newest-first from API; plot oldest-to-newest left-to-right
  const ordered = [...telemetryRows].reverse();
  const values = ordered.map((r) => Number(r[metricKey]));
  const timestamps = ordered.map((r) => r.event_timestamp);

  const metaByKey = {
    power_output_mw: { unit: "MW", color: "#34d399", decimals: 2, minSpan: 1.0 },
    grid_frequency_hz: { unit: "Hz", color: "#38bdf8", decimals: 2, minSpan: 1.2 },
    temperature_c: { unit: "°C", color: "#f59e0b", decimals: 1, minSpan: 10.0 },
    voltage_kv: { unit: "kV", color: "#a78bfa", decimals: 1, minSpan: 4.0 },
  };
  const cfg = metaByKey[metricKey] || metaByKey.power_output_mw;

  const rect = { left: 60, top: 10, width: width - 74, height: height - 34 };
  const extraRef = metricKey === "grid_frequency_hz" ? [49.4, 50.6] : [];
  const { min, max } = computeAxisBounds([...values, ...extraRef], cfg.minSpan, 0.14);

  if (metricKey === "grid_frequency_hz") {
    const yTop = mapPointToCanvas(0, 1, 50.5, min, max, rect).y;
    const yBot = mapPointToCanvas(0, 1, 49.5, min, max, rect).y;
    ctx.fillStyle = "rgba(16, 185, 129, 0.11)";
    ctx.fillRect(rect.left, yTop, rect.width, yBot - yTop);
  }

  drawGridAndAxes(ctx, rect, min, max, cfg.unit, timestamps, cfg.decimals);

  const points = values.map((v, idx) => mapPointToCanvas(idx, values.length, v, min, max, rect));
  const grad = ctx.createLinearGradient(0, rect.top, 0, rect.top + rect.height);
  grad.addColorStop(0, "rgba(56, 189, 248, 0.22)");
  grad.addColorStop(1, "rgba(56, 189, 248, 0.01)");

  drawPolyline(ctx, points, cfg.color, 2.2, { gradient: grad, bottomY: rect.top + rect.height });
}
