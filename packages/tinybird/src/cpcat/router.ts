import { CpCatHttpClient, type CpCatJsonResponse } from "./http";
import {
  queryAuditLog,
  queryExternalStatus,
  queryHeartbeatList,
  queryHeartbeatStatus,
  queryOnDemandHttpCheck,
  queryProtocolGet,
  queryProtocolList,
  queryProtocolListFacets,
  queryStatsGlobal,
} from "./pipe-logs";
import {
  queryHttpTimingPhases,
  queryProtocolMetrics,
  queryProtocolMetricsByInterval,
  queryProtocolMetricsByRegion,
  queryProtocolMetricsGlobal,
  queryProtocolMetricsLatency,
  queryProtocolWorkspace30d,
} from "./pipe-metrics";
import {
  queryFrozenBad15mBackfill,
  queryProtocolBad15m,
  queryProtocolStatusDaily,
  queryProtocolUptime,
} from "./pipe-status";
import { ensureCpCatAnalyticsSchema } from "./schema";
import { type MonitorProtocol, PROTOCOL_SPECS } from "./sql-builder";

const PROTO_PIPE_RE =
  /^endpoint__(http|tcp|dns|grpc|icmp)_(.+?)(?:__v\d+)?$/;
const DAYS_SUFFIX_RE = /_(\d+)d(?:_multi)?$/;

function extractDays(kind: string, fallback: number): number {
  const match = DAYS_SUFFIX_RE.exec(kind);
  if (!match?.[1]) return fallback;
  const parsed = Number(match[1]);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

/**
 * Drop-in CpCat ClickHouse HTTP backend for OpenStatus's Tinybird client.
 *
 * Intercepts `/v0/events?name=<datasource>` (NDJSON ingest) and
 * `/v0/pipes/<pipe>.json?...` (analytics queries) and executes them directly
 * against CpCat's raw clustered tables — zero Tinybird, zero Materialized Views.
 */
export class CpCatAnalyticsAdapter {
  private readonly client: CpCatHttpClient;

  constructor(baseUrl: string, token: string) {
    this.client = new CpCatHttpClient(baseUrl, token);
  }

  async handleRequest(
    rawUrl: string | URL,
    opts: RequestInit,
  ): Promise<unknown> {
    await ensureCpCatAnalyticsSchema(this.client);

    const parsed = typeof rawUrl === "string" ? new URL(rawUrl) : rawUrl;
    const pathname = parsed.pathname;

    // 1. Ingest: POST /v0/events?name=<datasource>
    if (pathname.endsWith("/v0/events")) {
      const datasource = parsed.searchParams.get("name") ?? "";
      const bodyStr =
        typeof opts.body === "string"
          ? opts.body
          : opts.body instanceof Uint8Array
            ? new TextDecoder().decode(opts.body)
            : "";
      return this.client.ingestNdjson(datasource, bodyStr);
    }

    // 2. Pipe query: GET/POST /v0/pipes/<pipeName>.json?...
    const pipeMatch = /\/v0\/pipes\/([^/]+?)\.json$/.exec(pathname);
    if (!pipeMatch?.[1]) {
      return {
        meta: [],
        data: [],
        rows: 0,
        statistics: { elapsed: 0, rows_read: 0, bytes_read: 0 },
      };
    }

    const pipeName = pipeMatch[1];
    return this.executePipe(pipeName, parsed.searchParams);
  }

  async executePipe(
    pipeName: string,
    params: URLSearchParams,
  ): Promise<CpCatJsonResponse> {
    // Standalone pipes
    if (pipeName === "endpoint__stats_global__v0") {
      return queryStatsGlobal(this.client);
    }
    if (pipeName === "endpoint__audit_log__v1") {
      return queryAuditLog(this.client, params);
    }
    if (pipeName === "endpoint__frozen_bad_15m_backfill__v0") {
      return queryFrozenBad15mBackfill(this.client, params);
    }
    if (pipeName === "get_result_for_on_demand_check_http") {
      return queryOnDemandHttpCheck(this.client, params);
    }
    if (pipeName === "endpoint__heartbeat_list__v0") {
      return queryHeartbeatList(this.client, params);
    }
    if (
      pipeName === "endpoint__heartbeat_status_45d__v0" ||
      pipeName === "endpoint__heartbeat_status_tz__v0"
    ) {
      return queryHeartbeatStatus(this.client, params);
    }
    if (pipeName.startsWith("endpoint__external_status_")) {
      return queryExternalStatus(this.client, pipeName, params);
    }

    // Protocol-parametric pipes: endpoint__<proto>_<kind>__v<N>
    const m = PROTO_PIPE_RE.exec(pipeName);
    if (!m) {
      console.warn(`[cpcat-analytics] unhandled pipe: ${pipeName}`);
      return {
        meta: [],
        data: [],
        rows: 0,
        statistics: { elapsed: 0, rows_read: 0, bytes_read: 0 },
      };
    }

    const proto = m[1] as MonitorProtocol;
    const kind = m[2] ?? "";
    const spec = PROTOCOL_SPECS[proto];

    if (kind.startsWith("timing_phases_")) {
      return queryHttpTimingPhases(this.client, extractDays(kind, 14), params);
    }
    if (kind.startsWith("list_facets_")) {
      return queryProtocolListFacets(
        this.client,
        spec,
        extractDays(kind, 14),
        params,
      );
    }
    if (kind.startsWith("list_")) {
      return queryProtocolList(this.client, spec, extractDays(kind, 14), params);
    }
    if (kind.startsWith("get_")) {
      return queryProtocolGet(this.client, spec, params);
    }
    if (kind.startsWith("metrics_by_interval_")) {
      return queryProtocolMetricsByInterval(
        this.client,
        spec,
        extractDays(kind, 1),
        params,
      );
    }
    if (
      kind.startsWith("metrics_by_region_") ||
      kind.startsWith("metrics_regions_")
    ) {
      return queryProtocolMetricsByRegion(
        this.client,
        spec,
        extractDays(kind, 14),
        params,
      );
    }
    if (kind.startsWith("metrics_global_")) {
      return queryProtocolMetricsGlobal(this.client, spec, params);
    }
    if (kind.startsWith("metrics_latency_")) {
      return queryProtocolMetricsLatency(
        this.client,
        spec,
        extractDays(kind, 1),
        params,
        kind.includes("_multi"),
      );
    }
    if (kind.startsWith("metrics_")) {
      return queryProtocolMetrics(
        this.client,
        spec,
        extractDays(kind, 1),
        params,
      );
    }
    if (kind === "status_bad_15m" || kind === "runs_bad_15m") {
      return queryProtocolBad15m(this.client, spec, params);
    }
    if (
      kind.startsWith("status_") ||
      kind.startsWith("runs_")
    ) {
      return queryProtocolStatusDaily(
        this.client,
        spec,
        extractDays(kind, 45),
        params,
      );
    }
    if (kind.startsWith("uptime_")) {
      return queryProtocolUptime(
        this.client,
        spec,
        extractDays(kind, 30),
        params,
      );
    }
    if (kind.startsWith("workspace_")) {
      return queryProtocolWorkspace30d(this.client, spec, params);
    }

    console.warn(`[cpcat-analytics] unhandled protocol pipe kind: ${pipeName}`);
    return {
      meta: [],
      data: [],
      rows: 0,
      statistics: { elapsed: 0, rows_read: 0, bytes_read: 0 },
    };
  }
}

let cachedAdapter: { key: string; adapter: CpCatAnalyticsAdapter } | null = null;

/**
 * Returns a `CpCatAnalyticsAdapter` when `CPCAT_ANALYTICS_URL` (or `CPCAT_URL`)
 * is configured in the environment, or `null` to fall back to stock Tinybird.
 */
export function getCpCatAnalyticsAdapter(): CpCatAnalyticsAdapter | null {
  const env: Record<string, string | undefined> = process.env;
  const url = env.CPCAT_ANALYTICS_URL || env.CPCAT_URL;
  if (!url) return null;
  const token =
    env.CPCAT_API_TOKEN || env.TINY_BIRD_API_KEY || env.TINYBIRD_TOKEN || "";
  const key = `${url}|${token}`;
  if (!cachedAdapter || cachedAdapter.key !== key) {
    cachedAdapter = {
      key,
      adapter: new CpCatAnalyticsAdapter(url, token),
    };
  }
  return cachedAdapter.adapter;
}
