/**
 * Pure state management, formatting, and XSS-safe helpers for the GridPulse dashboard.
 * Kept DOM-free so it runs identically in browsers and Node.js unit tests.
 */

export const MAX_POWER_POINTS = 60;
export const MAX_FREQUENCY_POINTS = 80;
export const MAX_DRAWER_TELEMETRY = 80;
export const MAX_FEED_ALERTS = 100;

export function escapeHtml(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

export function formatNumber(value, decimals = 2) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "--";
  }
  return Number(value).toFixed(decimals);
}

export function formatInt(value) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) {
    return "--";
  }
  return Number(value).toLocaleString("en-US");
}

export function formatTimeUtc(isoString) {
  if (!isoString) return "--";
  const date = new Date(isoString);
  if (Number.isNaN(date.getTime())) return "--";
  return date.toISOString().slice(11, 19);
}

export function formatAssetType(assetType) {
  switch (assetType) {
    case "wind_turbine":
      return { label: "Wind", badgeClass: "badge-wind" };
    case "solar_inverter":
      return { label: "Solar", badgeClass: "badge-solar" };
    case "battery_storage":
      return { label: "Battery", badgeClass: "badge-bess" };
    default:
      return { label: String(assetType || "Unknown"), badgeClass: "badge-neutral" };
  }
}

export function formatStatusBadge(status) {
  switch (status) {
    case "online":
    case "resolved":
      return "badge-emerald";
    case "degraded":
    case "warning":
    case "acknowledged":
      return "badge-warning";
    case "offline":
    case "critical":
    case "open":
      return "badge-critical";
    default:
      return "badge-neutral";
  }
}

export function buildQueryString(params) {
  const sp = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== null && value !== undefined && String(value).trim() !== "") {
      sp.set(key, String(value).trim());
    }
  }
  const qs = sp.toString();
  return qs ? `?${qs}` : "";
}

export function createInitialState() {
  return {
    health: null,
    metrics: null,
    sseStatus: "connecting",
    lastUpdatedIso: null,
    powerSeries: [],
    frequencySeries: [],
    assets: {
      items: [],
      total: 0,
      limit: 25,
      offset: 0,
      filters: {
        search: "",
        asset_type: "",
        region: "",
        status: "",
      },
    },
    feed: {
      tab: "active", // "active" | "commands" | "history" | "dlq"
      severity: "",
      rule_name: "",
      alerts: [],
      commands: [],
      dlq: [],
    },
    drawer: {
      open: false,
      assetId: null,
      asset: null,
      telemetry: [],
      alerts: [],
      selectedMetric: "power_output_mw",
    },
  };
}

export function pushMetricsSample(state, metrics) {
  state.metrics = metrics;
  state.lastUpdatedIso = metrics.timestamp || new Date().toISOString();

  const sampleTime = metrics.latest_event_timestamp || state.lastUpdatedIso;
  state.powerSeries.push({
    timestamp: sampleTime,
    total: Number(metrics.total_power_output_mw ?? 0),
    wind: Number(metrics.wind_power_mw ?? 0),
    solar: Number(metrics.solar_power_mw ?? 0),
    bess: Number(metrics.battery_net_power_mw ?? 0),
  });
  if (state.powerSeries.length > MAX_POWER_POINTS) {
    state.powerSeries.splice(0, state.powerSeries.length - MAX_POWER_POINTS);
  }

  if (metrics.avg_grid_frequency_hz !== null && metrics.avg_grid_frequency_hz !== undefined) {
    state.frequencySeries.push({
      timestamp: sampleTime,
      value: Number(metrics.avg_grid_frequency_hz),
      assetId: "GRID-AVG",
    });
    if (state.frequencySeries.length > MAX_FREQUENCY_POINTS) {
      state.frequencySeries.splice(0, state.frequencySeries.length - MAX_FREQUENCY_POINTS);
    }
  }
}

export function applyLiveTelemetryEvent(state, telemetry) {
  state.lastUpdatedIso = telemetry.ingested_at || telemetry.event_timestamp || new Date().toISOString();

  if (telemetry.grid_frequency_hz !== null && telemetry.grid_frequency_hz !== undefined) {
    state.frequencySeries.push({
      timestamp: telemetry.event_timestamp,
      value: Number(telemetry.grid_frequency_hz),
      assetId: telemetry.asset_id,
    });
    if (state.frequencySeries.length > MAX_FREQUENCY_POINTS) {
      state.frequencySeries.splice(0, state.frequencySeries.length - MAX_FREQUENCY_POINTS);
    }
  }

  let matchedAssetRow = false;
  for (const asset of state.assets.items) {
    if (asset.asset_id === telemetry.asset_id) {
      asset.latest_telemetry = {
        event_id: telemetry.event_id,
        event_timestamp: telemetry.event_timestamp,
        power_output_mw: telemetry.power_output_mw,
        voltage_kv: telemetry.voltage_kv,
        grid_frequency_hz: telemetry.grid_frequency_hz,
        temperature_c: telemetry.temperature_c,
        state_of_charge_pct: telemetry.state_of_charge_pct,
        wind_speed_mps: telemetry.wind_speed_mps,
        irradiance_wm2: telemetry.irradiance_wm2,
      };
      matchedAssetRow = true;
      break;
    }
  }

  let updatedDrawer = false;
  if (state.drawer.open && state.drawer.assetId === telemetry.asset_id) {
    const alreadyExists = state.drawer.telemetry.some((t) => t.event_id === telemetry.event_id);
    if (!alreadyExists) {
      state.drawer.telemetry.unshift(telemetry);
      if (state.drawer.telemetry.length > MAX_DRAWER_TELEMETRY) {
        state.drawer.telemetry.length = MAX_DRAWER_TELEMETRY;
      }
      if (state.drawer.asset) {
        state.drawer.asset.latest_telemetry = { ...telemetry };
      }
      updatedDrawer = true;
    }
  }

  return { matchedAssetRow, updatedDrawer };
}

export function alertMatchesFeedFilters(alert, feedState) {
  if (feedState.tab === "dlq" || feedState.tab === "commands") return false;
  if (feedState.tab === "active" && alert.status !== "open") return false;
  if (feedState.severity && alert.severity !== feedState.severity) return false;
  if (feedState.rule_name && alert.rule_name !== feedState.rule_name) return false;
  return true;
}

export function applyLiveAlertEvent(state, alert) {
  state.lastUpdatedIso = alert.detected_at || new Date().toISOString();

  // Increment local KPI metrics immediately for instant operator feedback
  if (state.metrics) {
    state.metrics.total_alerts = (state.metrics.total_alerts || 0) + 1;
    if (alert.status === "open") {
      state.metrics.open_alerts = (state.metrics.open_alerts || 0) + 1;
      if (alert.severity === "critical") {
        state.metrics.critical_open_alerts = (state.metrics.critical_open_alerts || 0) + 1;
      } else if (alert.severity === "warning") {
        state.metrics.warning_open_alerts = (state.metrics.warning_open_alerts || 0) + 1;
      }
    }
  }

  for (const asset of state.assets.items) {
    if (asset.asset_id === alert.asset_id) {
      if (alert.status === "open") {
        asset.open_alerts_count = (asset.open_alerts_count || 0) + 1;
      }
      if (alert.severity === "critical") {
        asset.status = "degraded";
      }
      break;
    }
  }

  let addedToFeed = false;
  if (alertMatchesFeedFilters(alert, state.feed)) {
    const exists = state.feed.alerts.some((a) => a.alert_id === alert.alert_id);
    if (!exists) {
      state.feed.alerts.unshift(alert);
      if (state.feed.alerts.length > MAX_FEED_ALERTS) {
        state.feed.alerts.length = MAX_FEED_ALERTS;
      }
      addedToFeed = true;
    }
  }

  let addedToDrawer = false;
  if (state.drawer.open && state.drawer.assetId === alert.asset_id) {
    const exists = state.drawer.alerts.some((a) => a.alert_id === alert.alert_id);
    if (!exists) {
      state.drawer.alerts.unshift(alert);
      addedToDrawer = true;
    }
  }

  return { addedToFeed, addedToDrawer };
}

export function applyAlertStatusPatch(state, updatedAlert) {
  if (state.feed.tab === "active" && updatedAlert.status !== "open") {
    state.feed.alerts = state.feed.alerts.filter((a) => a.alert_id !== updatedAlert.alert_id);
  } else {
    state.feed.alerts = state.feed.alerts.map((a) =>
      a.alert_id === updatedAlert.alert_id ? updatedAlert : a
    );
  }

  if (state.drawer.open) {
    state.drawer.alerts = state.drawer.alerts.map((a) =>
      a.alert_id === updatedAlert.alert_id ? updatedAlert : a
    );
  }
}

export function applyLiveCommandEvent(state, command) {
  state.lastUpdatedIso = command.issued_at || new Date().toISOString();

  if (state.metrics) {
    state.metrics.total_dispatch_commands = (state.metrics.total_dispatch_commands || 0) + 1;
    state.metrics.active_dispatch_commands = (state.metrics.active_dispatch_commands || 0) + 1;
  }

  const exists = state.feed.commands.some((c) => c.command_id === command.command_id);
  if (!exists) {
    state.feed.commands.unshift(command);
    if (state.feed.commands.length > MAX_FEED_ALERTS) {
      state.feed.commands.length = MAX_FEED_ALERTS;
    }
    return true;
  }
  return false;
}
