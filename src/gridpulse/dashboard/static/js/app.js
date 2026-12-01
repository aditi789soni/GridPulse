/**
 * GridPulse Live Control-Room Dashboard Controller.
 * Connects directly to FastAPI REST endpoints and /stream/live SSE stream.
 */

import { drawAssetHistoryChart, drawFrequencyChart, drawPowerChart } from "./charts.js";
import {
  applyAlertStatusPatch,
  applyLiveAlertEvent,
  applyLiveCommandEvent,
  applyLiveTelemetryEvent,
  buildQueryString,
  createInitialState,
  escapeHtml,
  formatAssetType,
  formatInt,
  formatNumber,
  formatStatusBadge,
  formatTimeUtc,
  pushMetricsSample,
} from "./state.js";

const state = createInitialState();
let sseSource = null;
let metricsRefreshTimer = null;
let searchDebounceTimer = null;
let pendingMetricsSync = false;
let rafPending = false;
let pendingRenderFlags = { table: false, drawer: false, charts: false, flashAssetId: null };

function scheduleStreamRender({ table = false, drawer = false, charts = false, flashAssetId = null }) {
  pendingRenderFlags.table ||= table;
  pendingRenderFlags.drawer ||= drawer;
  pendingRenderFlags.charts ||= charts;
  if (flashAssetId) pendingRenderFlags.flashAssetId = flashAssetId;
  if (rafPending) return;
  rafPending = true;
  requestAnimationFrame(() => {
    rafPending = false;
    const flags = pendingRenderFlags;
    pendingRenderFlags = { table: false, drawer: false, charts: false, flashAssetId: null };
    if (flags.table) renderAssetsTable(flags.flashAssetId);
    if (flags.drawer) renderDrawer();
    if (flags.charts) renderCharts();
  });
}

const el = (id) => document.getElementById(id);

async function apiFetchJson(url, options = {}) {
  const response = await fetch(url, {
    headers: { Accept: "application/json", ...(options.headers || {}) },
    ...options,
  });
  if (!response.ok) {
    let detail = `HTTP ${response.status}`;
    try {
      const body = await response.json();
      if (body && body.detail) detail = String(body.detail);
    } catch {
      // ignore non-JSON error body
    }
    throw new Error(detail);
  }
  return response.json();
}

function showGlobalError(title, detail) {
  el("global-error-title").textContent = title;
  el("global-error-detail").textContent = detail;
  el("global-error").classList.remove("hidden");
}

function clearGlobalError() {
  el("global-error").classList.add("hidden");
}

function setPillState(element, pillClass, text) {
  element.className = `pill ${pillClass}`;
  element.innerHTML = `<span class="dot"></span> ${escapeHtml(text)}`;
}

function renderHealth() {
  const h = state.health;
  if (!h) return;
  setPillState(
    el("health-postgres"),
    h.postgres_connected ? "pill-ok" : "pill-error",
    h.postgres_connected ? "PostgreSQL: Connected" : "PostgreSQL: Offline"
  );
  setPillState(
    el("health-kafka"),
    h.kafka_connected ? "pill-ok" : "pill-error",
    h.kafka_connected
      ? `Kafka KRaft: ${h.kafka_broker_count} Broker`
      : "Kafka KRaft: Offline"
  );
}

function renderSseStatus() {
  const statusEl = el("sse-status");
  if (state.sseStatus === "connected") {
    setPillState(statusEl, "pill-ok", "SSE: Live Stream");
  } else if (state.sseStatus === "reconnecting") {
    setPillState(statusEl, "pill-warn", "SSE: Reconnecting...");
  } else if (state.sseStatus === "disconnected") {
    setPillState(statusEl, "pill-error", "SSE: Disconnected");
  } else {
    setPillState(statusEl, "pill-neutral", "SSE: Connecting");
  }
}

function renderKpis() {
  const m = state.metrics;
  if (!m) return;

  el("last-updated").textContent = `Updated ${formatTimeUtc(state.lastUpdatedIso)} UTC`;

  // 1. Connected Assets & Health Distribution
  el("kpi-total-assets").textContent = formatInt(m.total_assets);
  el("kpi-reporting-badge").textContent = `${formatInt(m.reporting_assets)} reporting`;
  const totalAssets = Math.max(1, m.total_assets || 0);
  el("health-bar-online").style.width = `${((m.online_assets || 0) / totalAssets) * 100}%`;
  el("health-bar-degraded").style.width = `${((m.degraded_assets || 0) / totalAssets) * 100}%`;
  el("health-bar-offline").style.width = `${((m.offline_assets || 0) / totalAssets) * 100}%`;
  el("kpi-asset-health-text").textContent =
    `${m.online_assets} online · ${m.degraded_assets} degraded · ${m.offline_assets} offline`;

  // 2. Total Power Generation
  const capPct =
    m.total_rated_capacity_mw > 0
      ? Math.max(0, Math.min(100, (m.total_power_output_mw / m.total_rated_capacity_mw) * 100))
      : 0;
  el("kpi-total-mw").textContent = formatNumber(m.total_power_output_mw, 1);
  el("kpi-capacity-pct").textContent = `${capPct.toFixed(1)}% cap`;
  el("kpi-capacity-bar").style.width = `${capPct}%`;
  el("kpi-rated-capacity").textContent =
    `Rated capacity: ${formatNumber(m.total_rated_capacity_mw, 1)} MW`;

  // 3. Generation Mix
  el("kpi-wind-mw").textContent = `${formatNumber(m.wind_power_mw, 1)}`;
  el("kpi-solar-mw").textContent = `${formatNumber(m.solar_power_mw, 1)}`;
  const bessVal = Number(m.battery_net_power_mw ?? 0);
  el("kpi-bess-mw").textContent = `${bessVal >= 0 ? "+" : ""}${formatNumber(bessVal, 1)}`;

  const absSum =
    Math.abs(m.wind_power_mw || 0) +
    Math.abs(m.solar_power_mw || 0) +
    Math.abs(m.battery_net_power_mw || 0);
  if (absSum > 0) {
    el("mix-bar-wind").style.width = `${(Math.abs(m.wind_power_mw || 0) / absSum) * 100}%`;
    el("mix-bar-solar").style.width = `${(Math.abs(m.solar_power_mw || 0) / absSum) * 100}%`;
    el("mix-bar-bess").style.width = `${(Math.abs(m.battery_net_power_mw || 0) / absSum) * 100}%`;
  }

  // 4. Grid Frequency (50 Hz)
  el("kpi-avg-freq").textContent = formatNumber(m.avg_grid_frequency_hz, 4);
  const freqInBand =
    m.avg_grid_frequency_hz !== null &&
    m.avg_grid_frequency_hz >= 49.5 &&
    m.avg_grid_frequency_hz <= 50.5;
  const freqBadge = el("kpi-freq-badge");
  freqBadge.className = `badge ${freqInBand ? "badge-emerald" : "badge-critical"}`;
  freqBadge.textContent = m.avg_grid_frequency_hz === null ? "--" : freqInBand ? "NOMINAL" : "DRIFT";
  el("kpi-freq-spread").textContent =
    m.min_grid_frequency_hz !== null
      ? `${formatNumber(m.min_grid_frequency_hz, 2)}–${formatNumber(m.max_grid_frequency_hz, 2)}`
      : "--";
  el("kpi-avg-voltage").textContent = `${formatNumber(m.avg_voltage_kv, 2)} kV`;

  // 5. Active Alerts
  el("kpi-open-alerts").textContent = formatInt(m.open_alerts);
  el("kpi-alerts-total-badge").textContent = `${formatInt(m.total_alerts)} total`;
  el("kpi-critical-alerts").textContent = `${formatInt(m.critical_open_alerts)} Critical`;
  el("kpi-warning-alerts").textContent = `${formatInt(m.warning_open_alerts)} Warning`;

  // 6. Ingestion & DLQ
  el("kpi-telemetry-total").textContent = formatInt(m.total_telemetry_rows);
  el("kpi-telemetry-60s").textContent = formatInt(m.telemetry_rows_last_60s);
  el("kpi-dlq-total").textContent = formatInt(m.total_dlq_events);
  el("kpi-latency-badge").textContent =
    m.avg_recent_e2e_latency_ms !== null
      ? `${formatNumber(m.avg_recent_e2e_latency_ms, 0)} ms E2E`
      : "-- ms E2E";

  // Autonomous BESS Orchestration Status Badge
  const orchBadge = el("orchestration-badge");
  if (orchBadge) {
    const activeCmds = Number(m.active_dispatch_commands || 0);
    const totalCmds = Number(m.total_dispatch_commands || 0);
    if (activeCmds > 0) {
      orchBadge.className = "badge badge-emerald";
      orchBadge.textContent = `⚡ Auto-Dispatching (${activeCmds} BESS)`;
    } else {
      orchBadge.className = "badge badge-bess";
      orchBadge.textContent = `Auto-Dispatch: Ready (${formatInt(totalCmds)} sent)`;
    }
  }
}

function renderCharts() {
  const powerEmpty = el("power-chart-empty");
  const freqEmpty = el("frequency-chart-empty");

  powerEmpty.classList.toggle("hidden", state.powerSeries.length > 0);
  freqEmpty.classList.toggle("hidden", state.frequencySeries.length > 0);

  drawPowerChart(el("power-chart"), state.powerSeries);
  drawFrequencyChart(el("frequency-chart"), state.frequencySeries);

  if (state.drawer.open) {
    const histEmpty = el("asset-history-empty");
    histEmpty.classList.toggle("hidden", state.drawer.telemetry.length > 0);
    drawAssetHistoryChart(
      el("asset-history-chart"),
      state.drawer.telemetry,
      state.drawer.selectedMetric
    );
  }
}

function renderAssetsTable(flashAssetId = null) {
  const tbody = el("assets-tbody");
  const { items, total, limit, offset } = state.assets;

  el("assets-summary-text").textContent =
    `${formatInt(total)} matching renewable assets · Click any row to inspect live telemetry history`;

  if (items.length === 0) {
    tbody.innerHTML = `
      <tr>
        <td colspan="10" class="table-state">
          No assets match your current filters. Try clearing the search or filter criteria.
        </td>
      </tr>
    `;
  } else {
    tbody.innerHTML = items
      .map((asset) => {
        const typeInfo = formatAssetType(asset.asset_type);
        const statusClass = formatStatusBadge(asset.status);
        const lt = asset.latest_telemetry;
        const freqDrift =
          lt && (lt.grid_frequency_hz < 49.5 || lt.grid_frequency_hz > 50.5);
        const tempHot = lt && lt.temperature_c > 85.0;
        const voltSag = lt && lt.voltage_kv < 30.0;
        const flashClass = flashAssetId === asset.asset_id ? "row-flash" : "";

        return `
          <tr class="${flashClass}" data-asset-id="${escapeHtml(asset.asset_id)}">
            <td>
              <div class="asset-id-cell">
                <strong>${escapeHtml(asset.asset_id)}</strong>
                <span>${escapeHtml(asset.name)}</span>
              </div>
            </td>
            <td><span class="badge ${typeInfo.badgeClass}">${escapeHtml(typeInfo.label)}</span></td>
            <td>${escapeHtml(asset.region)}</td>
            <td><span class="badge ${statusClass}">${escapeHtml(asset.status)}</span></td>
            <td class="num">${lt ? formatNumber(lt.power_output_mw, 2) : "--"}</td>
            <td class="num ${freqDrift ? "val-drift" : ""}">${lt ? formatNumber(lt.grid_frequency_hz, 3) : "--"}</td>
            <td class="num ${voltSag ? "val-warn" : ""}">${lt ? formatNumber(lt.voltage_kv, 2) : "--"}</td>
            <td class="num ${tempHot ? "val-drift" : ""}">${lt ? formatNumber(lt.temperature_c, 1) : "--"}</td>
            <td class="num">
              ${
                asset.open_alerts_count > 0
                  ? `<span class="badge badge-critical">${formatInt(asset.open_alerts_count)}</span>`
                  : `<span class="muted-text">0</span>`
              }
            </td>
            <td class="num">
              <button type="button" class="btn btn-ghost btn-sm" data-inspect-id="${escapeHtml(asset.asset_id)}">
                Inspect
              </button>
            </td>
          </tr>
        `;
      })
      .join("");
  }

  const start = total === 0 ? 0 : offset + 1;
  const end = Math.min(offset + items.length, total);
  el("assets-pagination-info").textContent = `Showing ${start}–${end} of ${formatInt(total)}`;
  el("btn-assets-prev").disabled = offset <= 0;
  el("btn-assets-next").disabled = offset + limit >= total;
}

function renderFeed(flashItemId = null) {
  const listEl = el("feed-list");
  const toolbar = el("alerts-toolbar");
  const isDlq = state.feed.tab === "dlq";
  const isCommands = state.feed.tab === "commands";
  toolbar.classList.toggle("hidden", isDlq || isCommands);

  if (isCommands) {
    if (state.feed.commands.length === 0) {
      listEl.innerHTML = `<div class="empty-state">No BESS dispatch commands issued yet. Click "Test Dip (49.3 Hz)" above to watch closed-loop auto-dispatch in action!</div>`;
      return;
    }
    listEl.innerHTML = state.feed.commands
      .map((cmd) => {
        const isDischarge = cmd.action === "discharge";
        const actionClass = isDischarge ? "badge-emerald" : "badge-bess";
        const mwLabel = `${cmd.target_power_mw >= 0 ? "+" : ""}${formatNumber(cmd.target_power_mw, 2)} MW`;
        const flashClass = flashItemId === cmd.command_id ? "feed-dispatch" : "";
        return `
          <div class="feed-item ${flashClass}">
            <div class="feed-item-top">
              <div>
                <span class="feed-item-id" data-open-asset="${escapeHtml(cmd.asset_id)}">${escapeHtml(cmd.asset_id)}</span>
                <span class="badge ${actionClass}">${escapeHtml(cmd.action.toUpperCase())} ${escapeHtml(mwLabel)}</span>
              </div>
              <span class="badge badge-neutral">${formatNumber(cmd.trigger_frequency_hz, 3)} Hz</span>
            </div>
            <div class="feed-item-msg">${escapeHtml(cmd.reason)}</div>
            <div class="feed-item-meta">
              <span>Hold ${escapeHtml(cmd.duration_seconds)}s · ${escapeHtml(cmd.status)}</span>
              <span>${formatTimeUtc(cmd.issued_at)} UTC</span>
            </div>
          </div>
        `;
      })
      .join("");
    return;
  }

  if (isDlq) {
    if (state.feed.dlq.length === 0) {
      listEl.innerHTML = `<div class="empty-state">No Dead-Letter Queue rejection records found.</div>`;
      return;
    }
    listEl.innerHTML = state.feed.dlq
      .map(
        (evt) => `
        <div class="feed-item">
          <div class="feed-item-top">
            <span class="badge badge-critical">${escapeHtml(evt.error_type)}</span>
            <span class="muted-text">P${evt.kafka_partition ?? "-"} · Offset ${evt.kafka_offset ?? "-"}</span>
          </div>
          <div class="feed-item-msg">${escapeHtml(evt.error_message)}</div>
          <div class="feed-item-meta">
            <span>Key: ${escapeHtml(evt.raw_key || "none")}</span>
            <span>${formatTimeUtc(evt.received_at)} UTC</span>
          </div>
        </div>
      `
      )
      .join("");
    return;
  }

  if (state.feed.alerts.length === 0) {
    listEl.innerHTML = `<div class="empty-state">No alerts match the current view and filters.</div>`;
    return;
  }

  listEl.innerHTML = state.feed.alerts
    .map((alert) => {
      const sevClass = formatStatusBadge(alert.severity);
      const statusClass = formatStatusBadge(alert.status);
      const isNew = flashItemId === alert.alert_id ? "feed-new" : "";
      const actionButtons =
        alert.status === "open"
          ? `
            <button type="button" class="btn btn-ghost btn-sm" data-alert-action="acknowledged" data-alert-id="${escapeHtml(alert.alert_id)}">Ack</button>
            <button type="button" class="btn btn-ghost btn-sm" data-alert-action="resolved" data-alert-id="${escapeHtml(alert.alert_id)}">Resolve</button>
          `
          : `<span class="badge ${statusClass}">${escapeHtml(alert.status)}</span>`;

      return `
        <div class="feed-item ${isNew}">
          <div class="feed-item-top">
            <div>
              <span class="feed-item-id" data-open-asset="${escapeHtml(alert.asset_id)}">${escapeHtml(alert.asset_id)}</span>
              <span class="badge ${sevClass}">${escapeHtml(alert.severity)}</span>
            </div>
            <span class="badge badge-neutral">${escapeHtml(alert.rule_name)}</span>
          </div>
          <div class="feed-item-msg">${escapeHtml(alert.message)}</div>
          <div class="feed-item-meta">
            <span>${formatTimeUtc(alert.detected_at)} UTC</span>
            <div class="feed-actions">${actionButtons}</div>
          </div>
        </div>
      `;
    })
    .join("");
}

function renderDrawer() {
  const drawer = el("asset-drawer");
  const backdrop = el("drawer-backdrop");
  if (!state.drawer.open) {
    drawer.classList.add("hidden");
    backdrop.classList.add("hidden");
    return;
  }

  drawer.classList.remove("hidden");
  backdrop.classList.remove("hidden");

  const asset = state.drawer.asset;
  el("drawer-title").textContent = state.drawer.assetId || "--";

  if (!asset) {
    el("drawer-subtitle").textContent = "Loading asset metadata...";
    return;
  }

  const statusEl = el("drawer-status");
  statusEl.className = `badge ${formatStatusBadge(asset.status)}`;
  statusEl.textContent = asset.status;
  el("drawer-subtitle").textContent = `${asset.name} · ${asset.region}`;

  const lt = asset.latest_telemetry;
  let specificLabel = "Aux Sensor";
  let specificValue = "--";
  if (asset.asset_type === "wind_turbine") {
    specificLabel = "Wind Speed";
    specificValue = lt && lt.wind_speed_mps !== null ? `${formatNumber(lt.wind_speed_mps, 2)} m/s` : "--";
  } else if (asset.asset_type === "solar_inverter") {
    specificLabel = "Irradiance";
    specificValue = lt && lt.irradiance_wm2 !== null ? `${formatNumber(lt.irradiance_wm2, 0)} W/m²` : "--";
  } else if (asset.asset_type === "battery_storage") {
    specificLabel = "State of Charge";
    specificValue =
      lt && lt.state_of_charge_pct !== null ? `${formatNumber(lt.state_of_charge_pct, 1)}%` : "--";
  }

  el("drawer-meta").innerHTML = `
    <div class="meta-tile"><span>Rated Capacity</span><strong>${formatNumber(asset.rated_capacity_mw, 2)} MW</strong></div>
    <div class="meta-tile"><span>Live Power</span><strong>${lt ? `${formatNumber(lt.power_output_mw, 3)} MW` : "--"}</strong></div>
    <div class="meta-tile"><span>Frequency</span><strong>${lt ? `${formatNumber(lt.grid_frequency_hz, 4)} Hz` : "--"}</strong></div>
    <div class="meta-tile"><span>Feeder Voltage</span><strong>${lt ? `${formatNumber(lt.voltage_kv, 2)} kV` : "--"}</strong></div>
    <div class="meta-tile"><span>Temperature</span><strong>${lt ? `${formatNumber(lt.temperature_c, 1)} °C` : "--"}</strong></div>
    <div class="meta-tile"><span>${escapeHtml(specificLabel)}</span><strong>${escapeHtml(specificValue)}</strong></div>
  `;

  // Drawer alerts
  el("drawer-alerts-count").textContent = `${state.drawer.alerts.length} recent`;
  if (state.drawer.alerts.length === 0) {
    el("drawer-alerts-list").innerHTML = `<div class="empty-state">No alerts recorded for this asset.</div>`;
  } else {
    el("drawer-alerts-list").innerHTML = state.drawer.alerts
      .map(
        (a) => `
        <div class="feed-item">
          <div class="feed-item-top">
            <span class="badge ${formatStatusBadge(a.severity)}">${escapeHtml(a.severity)} · ${escapeHtml(a.rule_name)}</span>
            <span class="badge ${formatStatusBadge(a.status)}">${escapeHtml(a.status)}</span>
          </div>
          <div class="feed-item-msg">${escapeHtml(a.message)}</div>
          <div class="feed-item-meta"><span>${formatTimeUtc(a.detected_at)} UTC</span></div>
        </div>
      `
      )
      .join("");
  }

  // Drawer telemetry table
  el("drawer-readings-count").textContent = `${state.drawer.telemetry.length} samples`;
  const tbody = el("drawer-telemetry-tbody");
  if (state.drawer.telemetry.length === 0) {
    tbody.innerHTML = `<tr><td colspan="6" class="table-state">No telemetry readings stored for this asset yet.</td></tr>`;
  } else {
    tbody.innerHTML = state.drawer.telemetry
      .slice(0, 30)
      .map((row) => {
        const sensorVal =
          row.wind_speed_mps !== null && row.wind_speed_mps !== undefined
            ? `${formatNumber(row.wind_speed_mps, 1)} m/s`
            : row.irradiance_wm2 !== null && row.irradiance_wm2 !== undefined
              ? `${formatNumber(row.irradiance_wm2, 0)} W/m²`
              : row.state_of_charge_pct !== null && row.state_of_charge_pct !== undefined
                ? `${formatNumber(row.state_of_charge_pct, 1)}%`
                : "--";
        return `
          <tr>
            <td>${formatTimeUtc(row.event_timestamp)}</td>
            <td class="num">${formatNumber(row.power_output_mw, 3)}</td>
            <td class="num">${formatNumber(row.grid_frequency_hz, 4)}</td>
            <td class="num">${formatNumber(row.voltage_kv, 2)}</td>
            <td class="num">${formatNumber(row.temperature_c, 1)}</td>
            <td class="num">${escapeHtml(sensorVal)}</td>
          </tr>
        `;
      })
      .join("");
  }

  renderCharts();
}

async function loadHealth() {
  try {
    const res = await fetch("/health", { headers: { Accept: "application/json" } });
    const data = await res.json();
    state.health = data;
    renderHealth();
    if (!res.ok) {
      showGlobalError("Backend service degraded", "PostgreSQL or Kafka broker is unreachable.");
    } else {
      clearGlobalError();
    }
  } catch (err) {
    showGlobalError("Cannot reach GridPulse API", err.message);
  }
}

async function loadMetrics() {
  try {
    const data = await apiFetchJson("/metrics");
    pushMetricsSample(state, data);
    renderKpis();
    renderCharts();
  } catch (err) {
    showGlobalError("Failed to load live grid metrics", err.message);
  }
}

async function loadAssets() {
  const { limit, offset, filters } = state.assets;
  const qs = buildQueryString({
    limit,
    offset,
    search: filters.search,
    asset_type: filters.asset_type,
    region: filters.region,
    status: filters.status,
  });

  try {
    const data = await apiFetchJson(`/assets${qs}`);
    state.assets.items = data.items;
    state.assets.total = data.total;
    renderAssetsTable();
  } catch (err) {
    el("assets-tbody").innerHTML = `
      <tr>
        <td colspan="10" class="table-state">
          Error loading assets: ${escapeHtml(err.message)}
        </td>
      </tr>
    `;
  }
}

async function loadFeed() {
  try {
    if (state.feed.tab === "dlq") {
      const data = await apiFetchJson("/dlq?limit=50");
      state.feed.dlq = data.items;
    } else if (state.feed.tab === "commands") {
      const data = await apiFetchJson("/commands?limit=50");
      state.feed.commands = data.items;
    } else {
      const endpoint = state.feed.tab === "active" ? "/alerts/active" : "/alerts";
      const qs = buildQueryString({
        limit: 50,
        severity: state.feed.severity,
        rule_name: state.feed.rule_name,
      });
      const data = await apiFetchJson(`${endpoint}${qs}`);
      state.feed.alerts = data.items;
    }
    renderFeed();
  } catch (err) {
    el("feed-list").innerHTML = `
      <div class="empty-state">Error loading feed: ${escapeHtml(err.message)}</div>
    `;
  }
}

async function triggerFrequencyTest(deltaHz, buttonEl, label) {
  const originalText = buttonEl.textContent;
  buttonEl.disabled = true;
  buttonEl.textContent = "Injecting...";
  try {
    await apiFetchJson("/orchestration/disturbance", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        delta_hz: deltaHz,
        reason: `Control-room closed-loop test: ${label}`,
      }),
    });
    // Switch to Dispatch tab so the operator immediately sees autonomous BESS commands arrive
    const dispatchTab = document.querySelector('.tab[data-tab="commands"]');
    if (dispatchTab && state.feed.tab !== "commands") {
      dispatchTab.click();
    }
  } catch (err) {
    showGlobalError("Could not inject frequency disturbance", err.message);
  } finally {
    setTimeout(() => {
      buttonEl.disabled = false;
      buttonEl.textContent = originalText;
    }, 1500);
  }
}

async function openAssetDrawer(assetId) {
  state.drawer.open = true;
  state.drawer.assetId = assetId;
  state.drawer.asset = null;
  state.drawer.telemetry = [];
  state.drawer.alerts = [];
  renderDrawer();

  try {
    const [asset, telemetry, alerts] = await Promise.all([
      apiFetchJson(`/assets/${encodeURIComponent(assetId)}`),
      apiFetchJson(`/assets/${encodeURIComponent(assetId)}/telemetry?limit=60`),
      apiFetchJson(`/alerts?asset_id=${encodeURIComponent(assetId)}&limit=20`),
    ]);

    if (state.drawer.assetId !== assetId) return;
    state.drawer.asset = asset;
    state.drawer.telemetry = telemetry.items;
    state.drawer.alerts = alerts.items;
    renderDrawer();
  } catch (err) {
    el("drawer-subtitle").textContent = `Error loading asset: ${err.message}`;
  }
}

function closeAssetDrawer() {
  state.drawer.open = false;
  state.drawer.assetId = null;
  renderDrawer();
}

async function handleAlertAction(alertId, newStatus) {
  try {
    const updated = await apiFetchJson(`/alerts/${encodeURIComponent(alertId)}`, {
      method: "PATCH",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ status: newStatus }),
    });
    applyAlertStatusPatch(state, updated);
    renderFeed();
    if (state.drawer.open) renderDrawer();
    await Promise.all([loadMetrics(), loadAssets()]);
  } catch (err) {
    showGlobalError("Could not update alert status", err.message);
  }
}

function scheduleMetricsSync() {
  if (pendingMetricsSync) return;
  pendingMetricsSync = true;
  setTimeout(async () => {
    pendingMetricsSync = false;
    await loadMetrics();
  }, 2000);
}

function connectSse() {
  if (sseSource) {
    sseSource.close();
  }
  state.sseStatus = "connecting";
  renderSseStatus();

  sseSource = new EventSource("/stream/live?poll_interval_ms=800");

  sseSource.onopen = () => {
    state.sseStatus = "connected";
    renderSseStatus();
    clearGlobalError();
  };

  sseSource.addEventListener("snapshot", (event) => {
    try {
      const metrics = JSON.parse(event.data);
      pushMetricsSample(state, metrics);
      renderKpis();
      renderCharts();
    } catch {
      // ignore malformed frame
    }
  });

  sseSource.addEventListener("telemetry", (event) => {
    try {
      const telemetry = JSON.parse(event.data);
      const { matchedAssetRow, updatedDrawer } = applyLiveTelemetryEvent(state, telemetry);
      el("last-updated").textContent = `Updated ${formatTimeUtc(state.lastUpdatedIso)} UTC`;
      scheduleStreamRender({
        table: matchedAssetRow,
        drawer: updatedDrawer,
        charts: true,
        flashAssetId: matchedAssetRow ? telemetry.asset_id : null,
      });
      scheduleMetricsSync();
    } catch {
      // ignore malformed frame
    }
  });

  sseSource.addEventListener("alert", (event) => {
    try {
      const alert = JSON.parse(event.data);
      const { addedToFeed, addedToDrawer } = applyLiveAlertEvent(state, alert);
      renderKpis();
      if (addedToFeed) renderFeed(alert.alert_id);
      if (addedToDrawer) renderDrawer();
      scheduleMetricsSync();
    } catch {
      // ignore malformed frame
    }
  });

  sseSource.addEventListener("command", (event) => {
    try {
      const cmd = JSON.parse(event.data);
      const added = applyLiveCommandEvent(state, cmd);
      renderKpis();
      if (added && state.feed.tab === "commands") {
        renderFeed(cmd.command_id);
      }
      scheduleMetricsSync();
    } catch {
      // ignore malformed frame
    }
  });

  sseSource.addEventListener("heartbeat", (event) => {
    try {
      const beat = JSON.parse(event.data);
      state.lastUpdatedIso = beat.timestamp;
      el("last-updated").textContent = `Live ${formatTimeUtc(beat.timestamp)} UTC`;
    } catch {
      // ignore
    }
  });

  sseSource.onerror = () => {
    state.sseStatus = "reconnecting";
    renderSseStatus();
  };
}

function bindEvents() {
  el("btn-refresh").addEventListener("click", () => refreshAll());
  el("btn-test-underfreq").addEventListener("click", (e) =>
    triggerFrequencyTest(-0.72, e.currentTarget, "Under-Frequency 49.3 Hz")
  );
  el("btn-test-overfreq").addEventListener("click", (e) =>
    triggerFrequencyTest(0.7, e.currentTarget, "Over-Frequency 50.7 Hz")
  );
  el("btn-retry-connection").addEventListener("click", () => {
    refreshAll();
    connectSse();
  });

  // Asset Filters
  el("filter-search").addEventListener("input", (e) => {
    clearTimeout(searchDebounceTimer);
    searchDebounceTimer = setTimeout(() => {
      state.assets.filters.search = e.target.value;
      state.assets.offset = 0;
      loadAssets();
    }, 250);
  });

  for (const [elementId, filterKey] of [
    ["filter-type", "asset_type"],
    ["filter-region", "region"],
    ["filter-status", "status"],
  ]) {
    el(elementId).addEventListener("change", (e) => {
      state.assets.filters[filterKey] = e.target.value;
      state.assets.offset = 0;
      loadAssets();
    });
  }

  el("btn-clear-filters").addEventListener("click", () => {
    state.assets.filters = { search: "", asset_type: "", region: "", status: "" };
    state.assets.offset = 0;
    el("filter-search").value = "";
    el("filter-type").value = "";
    el("filter-region").value = "";
    el("filter-status").value = "";
    loadAssets();
  });

  // Asset Table Pagination & Row Inspect
  el("btn-assets-prev").addEventListener("click", () => {
    state.assets.offset = Math.max(0, state.assets.offset - state.assets.limit);
    loadAssets();
  });

  el("btn-assets-next").addEventListener("click", () => {
    if (state.assets.offset + state.assets.limit < state.assets.total) {
      state.assets.offset += state.assets.limit;
      loadAssets();
    }
  });

  el("assets-tbody").addEventListener("click", (e) => {
    const inspectBtn = e.target.closest("[data-inspect-id]");
    const row = e.target.closest("tr[data-asset-id]");
    const assetId = inspectBtn?.dataset.inspectId || row?.dataset.assetId;
    if (assetId) openAssetDrawer(assetId);
  });

  // Feed Tabs & Alert Actions
  document.querySelectorAll(".tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".tab").forEach((b) => {
        b.classList.remove("active");
        b.setAttribute("aria-selected", "false");
      });
      btn.classList.add("active");
      btn.setAttribute("aria-selected", "true");
      state.feed.tab = btn.dataset.tab;
      loadFeed();
    });
  });

  el("filter-alert-severity").addEventListener("change", (e) => {
    state.feed.severity = e.target.value;
    loadFeed();
  });

  el("filter-alert-rule").addEventListener("change", (e) => {
    state.feed.rule_name = e.target.value;
    loadFeed();
  });

  el("feed-list").addEventListener("click", (e) => {
    const actionBtn = e.target.closest("[data-alert-action]");
    if (actionBtn) {
      handleAlertAction(actionBtn.dataset.alertId, actionBtn.dataset.alertAction);
      return;
    }
    const assetTrigger = e.target.closest("[data-open-asset]");
    if (assetTrigger) {
      openAssetDrawer(assetTrigger.dataset.openAsset);
    }
  });

  // Drawer Controls
  el("btn-close-drawer").addEventListener("click", closeAssetDrawer);
  el("drawer-backdrop").addEventListener("click", closeAssetDrawer);
  el("drawer-metric-select").addEventListener("change", (e) => {
    state.drawer.selectedMetric = e.target.value;
    renderCharts();
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape" && state.drawer.open) closeAssetDrawer();
  });

  window.addEventListener("resize", () => renderCharts());
}

async function refreshAll() {
  await Promise.all([loadHealth(), loadMetrics(), loadAssets(), loadFeed()]);
}

async function init() {
  bindEvents();
  await refreshAll();
  connectSse();

  // Periodic health, metrics, and asset status sync (every 10s) as a resilience safety net
  metricsRefreshTimer = setInterval(() => {
    loadHealth();
    loadMetrics();
    loadAssets();
  }, 10000);
}

window.addEventListener("beforeunload", () => {
  if (sseSource) sseSource.close();
  if (metricsRefreshTimer) clearInterval(metricsRefreshTimer);
});

init();
