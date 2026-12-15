import type { CpCatHttpClient, CpCatJsonResponse } from "./http";
import {
  coerceNumericFields,
  monitorIdPredicate,
  monitorIdsPredicate,
  type ProtocolTableSpec,
  regionsPredicate,
  splitCsvParam,
  sqlInt,
  sqlIntList,
  sqlString,
  sqlStringList,
  windowCutoffMs,
} from "./sql-builder";

const LOG_NUMERIC_COLS = [
  "latency",
  "statusCode",
  "error",
  "timestamp",
  "cronTimestamp",
  "attempts",
  "grpcCode",
  "latencyMin",
  "latencyMax",
  "packetsSent",
  "packetsReceived",
  "count",
  "ok",
  "degraded",
  "version",
  "fetched_at",
  "updated_at",
  "external_service_id",
  "had_maintenance",
  "snapshot_count",
  "bodyTruncated",
  "requestId",
];

function wrapResponse(
  res: CpCatJsonResponse,
  data: Record<string, unknown>[],
): CpCatJsonResponse {
  return { ...res, data, rows: data.length };
}

function buildListFilters(
  spec: ProtocolTableSpec,
  days: number,
  params: URLSearchParams,
): string {
  const monitorId = params.get("monitorId") ?? "";
  const clauses: string[] = [monitorIdPredicate(spec, monitorId)];

  const fromDate = params.get("fromDate");
  if (fromDate) {
    clauses.push(`cronTimestamp >= ${sqlInt(fromDate)}`);
  } else {
    clauses.push(`cronTimestamp >= ${windowCutoffMs(days)}`);
  }
  const toDate = params.get("toDate");
  if (toDate) {
    clauses.push(`cronTimestamp <= ${sqlInt(toDate)}`);
  }
  const cursor = params.get("cursor");
  const direction = params.get("direction") ?? "next";
  if (cursor) {
    clauses.push(
      direction === "prev"
        ? `cronTimestamp > ${sqlInt(cursor)}`
        : `cronTimestamp < ${sqlInt(cursor)}`,
    );
  }
  const regions = splitCsvParam(params.get("regions"));
  if (regions.length > 0) {
    clauses.push(`region IN ${sqlStringList(regions)}`);
  }
  const statuses = splitCsvParam(params.get("status"));
  if (statuses.length > 0) {
    clauses.push(`requestStatus IN ${sqlStringList(statuses)}`);
  }
  const triggers = splitCsvParam(params.get("trigger"));
  if (triggers.length > 0) {
    clauses.push(`trigger IN ${sqlStringList(triggers)}`);
  }
  const attempts = splitCsvParam(params.get("attempts"));
  if (attempts.length > 0) {
    clauses.push(`attempts IN ${sqlIntList(attempts)}`);
  }
  if (spec.hasStatusCode) {
    const statusCodes = splitCsvParam(params.get("statusCodes"));
    if (statusCodes.length > 0) {
      clauses.push(`statusCode IN ${sqlIntList(statusCodes)}`);
    }
  }
  const latencyMin = params.get("latencyMin");
  if (latencyMin) {
    clauses.push(`latency >= ${sqlInt(latencyMin)}`);
  }
  const latencyMax = params.get("latencyMax");
  if (latencyMax) {
    clauses.push(`latency <= ${sqlInt(latencyMax)}`);
  }
  return clauses.join(" AND ");
}

export async function queryProtocolList(
  client: CpCatHttpClient,
  spec: ProtocolTableSpec,
  days: number,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const limit = Math.min(500, Math.max(1, Number(sqlInt(params.get("limit") ?? "50", 50))));
  const direction = params.get("direction") ?? "next";
  const orderDir = direction === "prev" ? "ASC" : "DESC";
  const where = buildListFilters(spec, days, params);

  const sql = `
    SELECT *
    FROM ${spec.table}
    WHERE ${where}
    ORDER BY cronTimestamp ${orderDir}
    LIMIT ${limit}
  `;
  const res = await client.queryJson(sql);
  const rows = coerceNumericFields(res.data, LOG_NUMERIC_COLS).map((r) => {
    const ts = Number(r.cronTimestamp ?? r.timestamp ?? Date.now());
    return {
      time: new Date(Number.isFinite(ts) ? ts : Date.now())
        .toISOString()
        .replace("T", " ")
        .slice(0, 19),
      ...r,
    };
  });
  return wrapResponse(res, rows);
}

export async function queryProtocolListFacets(
  client: CpCatHttpClient,
  spec: ProtocolTableSpec,
  days: number,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const where = buildListFilters(spec, days, params);
  const statusCodePart = spec.hasStatusCode
    ? `
    UNION ALL
    SELECT 'statusCode' AS field, toString(statusCode) AS value, count() AS count
    FROM ${spec.table}
    WHERE ${where} AND statusCode IS NOT NULL
    GROUP BY statusCode`
    : "";

  const sql = `
    SELECT 'region' AS field, toString(region) AS value, count() AS count
    FROM ${spec.table}
    WHERE ${where}
    GROUP BY region
    UNION ALL
    SELECT 'requestStatus' AS field, toString(requestStatus) AS value, count() AS count
    FROM ${spec.table}
    WHERE ${where} AND requestStatus IS NOT NULL
    GROUP BY requestStatus
    UNION ALL
    SELECT 'trigger' AS field, toString(trigger) AS value, count() AS count
    FROM ${spec.table}
    WHERE ${where} AND trigger IS NOT NULL
    GROUP BY trigger
    UNION ALL
    SELECT 'attempts' AS field, toString(attempts) AS value, count() AS count
    FROM ${spec.table}
    WHERE ${where}
    GROUP BY attempts${statusCodePart}
    UNION ALL
    SELECT '__summary' AS field, 'total' AS value, count() AS count
    FROM ${spec.table}
    WHERE ${where}
    UNION ALL
    SELECT '__summary' AS field, 'filtered' AS value, count() AS count
    FROM ${spec.table}
    WHERE ${where}
  `;
  const res = await client.queryJson(sql);
  return wrapResponse(res, coerceNumericFields(res.data, ["count"]));
}

export async function queryProtocolGet(
  client: CpCatHttpClient,
  spec: ProtocolTableSpec,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const clauses: string[] = [];
  const monitorId = params.get("monitorId");
  if (monitorId) clauses.push(monitorIdPredicate(spec, monitorId));
  const id = params.get("id");
  if (id) clauses.push(`id = ${sqlString(id)}`);
  const timestamp = params.get("timestamp");
  if (timestamp) clauses.push(`timestamp = ${sqlInt(timestamp)}`);
  const cronTimestamp = params.get("cronTimestamp");
  if (cronTimestamp) clauses.push(`cronTimestamp = ${sqlInt(cronTimestamp)}`);
  const region = params.get("region");
  if (region) clauses.push(`region = ${sqlString(region)}`);

  if (clauses.length === 0) {
    return {
      meta: [],
      data: [],
      rows: 0,
      statistics: { elapsed: 0, rows_read: 0, bytes_read: 0 },
    };
  }
  const sql = `
    SELECT *
    FROM ${spec.table}
    WHERE ${clauses.join(" AND ")}
    LIMIT 1
  `;
  const res = await client.queryJson(sql);
  return wrapResponse(res, coerceNumericFields(res.data, LOG_NUMERIC_COLS));
}

export async function queryOnDemandHttpCheck(
  client: CpCatHttpClient,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const requestId = params.get("requestId") ?? "0";
  const sql = `
    SELECT *
    FROM check_response_http__v0
    WHERE requestId = ${sqlInt(requestId)}
    ORDER BY timestamp DESC
  `;
  const res = await client.queryJson(sql);
  return wrapResponse(res, coerceNumericFields(res.data, LOG_NUMERIC_COLS));
}

export async function queryStatsGlobal(
  client: CpCatHttpClient,
): Promise<CpCatJsonResponse> {
  const sql = `
    SELECT count() AS pings
    FROM ping_response__v8
  `;
  const res = await client.queryJson(sql);
  return wrapResponse(res, coerceNumericFields(res.data, ["pings"]));
}

export async function queryAuditLog(
  client: CpCatHttpClient,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const limit = Math.min(200, Math.max(1, Number(sqlInt(params.get("limit") ?? "50", 50))));
  const workspaceId = params.get("workspaceId");
  const where = workspaceId
    ? `WHERE metadata LIKE ${sqlString(`%${workspaceId}%`)}`
    : "";
  const sql = `
    SELECT action, actor, id, targets, metadata, timestamp, version
    FROM audit_log__v0
    ${where}
    ORDER BY timestamp DESC
    LIMIT ${limit}
  `;
  const res = await client.queryJson(sql);
  return wrapResponse(res, coerceNumericFields(res.data, LOG_NUMERIC_COLS));
}

export async function queryHeartbeatList(
  client: CpCatHttpClient,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const monitorId = params.get("monitorId") ?? "0";
  const limit = Math.min(200, Math.max(1, Number(sqlInt(params.get("limit") ?? "50", 50))));
  const sql = `
    SELECT *
    FROM heartbeat_ping__v0
    WHERE monitorId = ${sqlInt(monitorId)}
    ORDER BY timestamp DESC
    LIMIT ${limit}
  `;
  const res = await client.queryJson(sql);
  return wrapResponse(res, coerceNumericFields(res.data, LOG_NUMERIC_COLS));
}

export async function queryHeartbeatStatus(
  client: CpCatHttpClient,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const monitorIds = splitCsvParam(params.get("monitorIds"));
  const tz = params.get("timezone") || "UTC";
  const cutoff = windowCutoffMs(46);
  const where =
    monitorIds.length > 0
      ? `monitorId IN ${sqlIntList(monitorIds)}`
      : "1 = 0";
  const sql = `
    SELECT
      intDiv(timestamp, 86400000) * 86400000 AS dayMs,
      monitorId,
      count() AS count,
      countIf(kind = 'success') AS ok,
      countIf(kind = 'degraded') AS degraded,
      countIf(kind = 'error' OR kind = 'fail') AS error
    FROM heartbeat_ping__v0
    WHERE ${where} AND timestamp >= ${cutoff}
    GROUP BY dayMs, monitorId
    ORDER BY dayMs DESC
  `;
  const res = await client.queryJson(sql);
  const fmt = new Intl.DateTimeFormat("en-CA", {
    timeZone: tz,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  });
  const rows = coerceNumericFields(res.data, [
    "dayMs",
    "count",
    "ok",
    "degraded",
    "error",
  ]).map((r) => ({
    day: fmt.format(new Date(Number(r.dayMs) || Date.now())),
    monitorId: r.monitorId,
    count: r.count ?? 0,
    ok: r.ok ?? 0,
    degraded: r.degraded ?? 0,
    error: r.error ?? 0,
  }));
  return wrapResponse(res, rows);
}

export async function queryExternalStatus(
  client: CpCatHttpClient,
  pipeName: string,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  if (pipeName.includes("component_latest")) {
    const ids = splitCsvParam(params.get("componentIds"));
    const where = ids.length > 0 ? `WHERE component_id IN ${sqlStringList(ids)}` : "";
    const sql = `
      SELECT component_id, external_service_id, indicator, status, fetched_at
      FROM external_status_component__v0
      ${where}
      ORDER BY fetched_at DESC
      LIMIT 200
    `;
    const res = await client.queryJson(sql);
    return wrapResponse(res, coerceNumericFields(res.data, LOG_NUMERIC_COLS));
  }
  if (pipeName.includes("latest")) {
    const ids = splitCsvParam(params.get("ids"));
    const where = ids.length > 0 ? `WHERE id IN ${sqlStringList(ids)}` : "";
    const sql = `
      SELECT id, indicator, status, status_message, fetched_at, updated_at, time_zone
      FROM external_status__v1
      ${where}
      ORDER BY fetched_at DESC
      LIMIT 200
    `;
    const res = await client.queryJson(sql);
    return wrapResponse(res, coerceNumericFields(res.data, LOG_NUMERIC_COLS));
  }
  return {
    meta: [],
    data: [],
    rows: 0,
    statistics: { elapsed: 0, rows_read: 0, bytes_read: 0 },
  };
}
