import assert from "node:assert/strict";
import test from "node:test";

import { computeAxisBounds, mapPointToCanvas } from "../../src/gridpulse/dashboard/static/js/charts.js";
import {
  MAX_FREQUENCY_POINTS,
  MAX_POWER_POINTS,
  applyAlertStatusPatch,
  applyLiveAlertEvent,
  applyLiveCommandEvent,
  applyLiveTelemetryEvent,
  buildQueryString,
  createInitialState,
  escapeHtml,
  formatAssetType,
  formatNumber,
  formatTimeUtc,
  pushMetricsSample,
} from "../../src/gridpulse/dashboard/static/js/state.js";

test("escapeHtml prevents XSS injection in dynamic UI strings", () => {
  const dirty = `<script>alert("xss" & 'bad')</script>`;
  assert.equal(
    escapeHtml(dirty),
    "&lt;script&gt;alert(&quot;xss&quot; &amp; &#39;bad&#39;)&lt;/script&gt;"
  );
});

test("format helpers and buildQueryString handle valid and empty inputs", () => {
  assert.equal(formatNumber(49.9876, 2), "49.99");
  assert.equal(formatNumber(null, 2), "--");
  assert.equal(formatTimeUtc("2026-11-30T14:32:42.190Z"), "14:32:42");
  assert.equal(formatAssetType("wind_turbine").label, "Wind");
  assert.equal(formatAssetType("battery_storage").label, "Battery");

  const qs = buildQueryString({
    limit: 25,
    offset: 0,
    search: "  WIND-001  ",
    asset_type: "",
    region: null,
  });
  assert.equal(qs, "?limit=25&offset=0&search=WIND-001");
});

test("pushMetricsSample updates rolling power and frequency buffers with caps", () => {
  const state = createInitialState();

  for (let i = 0; i < MAX_POWER_POINTS + 10; i++) {
    pushMetricsSample(state, {
      timestamp: `2026-11-30T14:00:${String(i % 60).padStart(2, "0")}Z`,
      total_power_output_mw: 180 + i,
      wind_power_mw: 100,
      solar_power_mw: 70,
      battery_net_power_mw: 10 + i,
      avg_grid_frequency_hz: 50.0,
    });
  }

  assert.equal(state.powerSeries.length, MAX_POWER_POINTS);
  assert.equal(state.powerSeries.at(-1).total, 180 + MAX_POWER_POINTS + 9);
  assert.ok(state.frequencySeries.length <= MAX_FREQUENCY_POINTS);
});

test("applyLiveTelemetryEvent updates matching asset row, frequency series, and open drawer", () => {
  const state = createInitialState();
  state.assets.items = [
    {
      asset_id: "WIND-001",
      name: "Wind Turbine 001",
      asset_type: "wind_turbine",
      status: "online",
      latest_telemetry: null,
      open_alerts_count: 0,
    },
  ];
  state.drawer.open = true;
  state.drawer.assetId = "WIND-001";
  state.drawer.asset = { ...state.assets.items[0] };

  const telemetry = {
    event_id: "evt-1",
    asset_id: "WIND-001",
    event_timestamp: "2026-11-30T15:00:01Z",
    ingested_at: "2026-11-30T15:00:01.120Z",
    power_output_mw: 4.35,
    voltage_kv: 33.1,
    grid_frequency_hz: 50.02,
    temperature_c: 54.1,
    wind_speed_mps: 11.4,
  };

  const first = applyLiveTelemetryEvent(state, telemetry);
  assert.equal(first.matchedAssetRow, true);
  assert.equal(first.updatedDrawer, true);
  assert.equal(state.assets.items[0].latest_telemetry.power_output_mw, 4.35);
  assert.equal(state.drawer.telemetry.length, 1);
  assert.equal(state.frequencySeries.length, 1);

  // Duplicate event_id should not duplicate drawer telemetry rows
  const duplicate = applyLiveTelemetryEvent(state, telemetry);
  assert.equal(duplicate.updatedDrawer, false);
  assert.equal(state.drawer.telemetry.length, 1);
});

test("applyLiveAlertEvent and applyAlertStatusPatch maintain KPIs, feed, and filters", () => {
  const state = createInitialState();
  state.metrics = {
    total_alerts: 10,
    open_alerts: 4,
    critical_open_alerts: 2,
    warning_open_alerts: 2,
  };
  state.assets.items = [
    { asset_id: "SOLAR-005", status: "online", open_alerts_count: 0 },
  ];
  state.feed.tab = "active";
  state.feed.severity = "critical";

  const warningAlert = {
    alert_id: "alt-warn",
    asset_id: "SOLAR-005",
    rule_name: "voltage_sag",
    severity: "warning",
    status: "open",
    message: "Minor voltage sag",
    detected_at: "2026-11-30T15:01:00Z",
  };
  const critAlert = {
    alert_id: "alt-crit",
    asset_id: "SOLAR-005",
    rule_name: "grid_frequency_drift",
    severity: "critical",
    status: "open",
    message: "Under-frequency 49.1 Hz",
    detected_at: "2026-11-30T15:01:02Z",
  };

  // Warning filtered out of active feed because severity filter is critical
  const resWarn = applyLiveAlertEvent(state, warningAlert);
  assert.equal(resWarn.addedToFeed, false);
  assert.equal(state.metrics.warning_open_alerts, 3);

  // Critical matches filter, flips asset status to degraded, and appears in feed
  const resCrit = applyLiveAlertEvent(state, critAlert);
  assert.equal(resCrit.addedToFeed, true);
  assert.equal(state.feed.alerts.length, 1);
  assert.equal(state.assets.items[0].status, "degraded");
  assert.equal(state.metrics.critical_open_alerts, 3);

  // Resolving the critical alert removes it from the Active tab
  applyAlertStatusPatch(state, { ...critAlert, status: "resolved" });
  assert.equal(state.feed.alerts.length, 0);
});

test("chart axis bounds and coordinate mapping produce accurate canvas positions", () => {
  const flatBounds = computeAxisBounds([50.0, 50.0], 1.0);
  assert.equal(flatBounds.min, 49.5);
  assert.equal(flatBounds.max, 50.5);

  const rect = { left: 50, top: 10, width: 400, height: 200 };
  const pStart = mapPointToCanvas(0, 5, 49.5, 49.5, 50.5, rect);
  const pMid = mapPointToCanvas(2, 5, 50.0, 49.5, 50.5, rect);
  const pEnd = mapPointToCanvas(4, 5, 50.5, 49.5, 50.5, rect);

  assert.deepEqual(pStart, { x: 50, y: 210 });
  assert.deepEqual(pMid, { x: 250, y: 110 });
  assert.deepEqual(pEnd, { x: 450, y: 10 });
});

test("applyLiveCommandEvent deduplicates and increments BESS dispatch metrics", () => {
  const state = createInitialState();
  state.metrics = { total_dispatch_commands: 2, active_dispatch_commands: 0 };

  const cmd = {
    command_id: "cmd-001",
    asset_id: "BESS-004",
    action: "discharge",
    target_power_mw: 7.2,
    trigger_frequency_hz: 49.28,
    duration_seconds: 12,
    status: "dispatched",
    reason: "Under-frequency stabilization",
    issued_at: "2026-12-01T06:00:00Z",
  };

  assert.equal(applyLiveCommandEvent(state, cmd), true);
  assert.equal(state.feed.commands.length, 1);
  assert.equal(state.metrics.total_dispatch_commands, 3);
  assert.equal(state.metrics.active_dispatch_commands, 1);

  // Duplicate command_id ignored
  assert.equal(applyLiveCommandEvent(state, cmd), false);
  assert.equal(state.feed.commands.length, 1);
});
