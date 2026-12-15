import type { CpCatHttpClient, CpCatJsonResponse } from "./http";
import {
  coerceNumericFields,
  monitorIdPredicate,
  monitorIdsPredicate,
  type ProtocolTableSpec,
  splitCsvParam,
  sqlInt,
  windowCutoffMs,
} from "./sql-builder";

const STATUS_NUMERIC_COLS = [
  "count",
  "ok",
  "success",
  "degraded",
  "error",
  "bucket",
];

function wrapResponse(
  res: CpCatJsonResponse,
  data: Record<string, unknown>[],
): CpCatJsonResponse {
  return { ...res, data, rows: data.length };
}

/**
 * Daily status rollup (`status_7d`, `status_45d`, `status_15m`).
 * Groups raw check rows by UTC day (or local calendar day in `timezone`) directly
 * from the clustered raw table without any Materialized Views.
 */
export async function queryProtocolStatusDaily(
  client: CpCatHttpClient,
  spec: ProtocolTableSpec,
  defaultDays: number,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const monitorIds = splitCsvParam(params.get("monitorIds"));
  const days = Math.max(
    1,
    Number(sqlInt(params.get("days") ?? String(defaultDays), defaultDays)),
  );
  const cutoff = windowCutoffMs(days + 1);
  const tz = params.get("timezone") || "UTC";

  const sql = `
    SELECT
      intDiv(cronTimestamp, 86400000) * 86400000 AS dayMs,
      monitorId,
      count() AS count,
      countIf(requestStatus = 'success') AS ok,
      countIf(requestStatus = 'degraded') AS degraded,
      countIf(requestStatus = 'error') AS error
    FROM ${spec.table}
    WHERE ${monitorIdsPredicate(spec, monitorIds)}
      AND cronTimestamp >= ${cutoff}
    GROUP BY dayMs, monitorId
    ORDER BY dayMs DESC
  `;
  const res = await client.queryJson<{
    dayMs: number | string;
    monitorId: string | number;
    count: number | string;
    ok: number | string;
    degraded: number | string;
    error: number | string;
  }>(sql);

  const fmt = new Intl.DateTimeFormat("en-CA", {
    timeZone: tz,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  });

  const rows = coerceNumericFields(res.data, [
    ...STATUS_NUMERIC_COLS,
    "dayMs",
  ]).map((r) => {
    const ms = Number(r.dayMs);
    const day = Number.isFinite(ms)
      ? fmt.format(new Date(ms))
      : new Date().toISOString().slice(0, 10);
    return {
      day,
      monitorId: r.monitorId,
      count: r.count ?? 0,
      ok: r.ok ?? 0,
      degraded: r.degraded ?? 0,
      error: r.error ?? 0,
    };
  });

  return wrapResponse(res, rows);
}

/**
 * 15-minute bad-bucket rollup (`status_bad_15m`, `runs_bad_15m`).
 */
export async function queryProtocolBad15m(
  client: CpCatHttpClient,
  spec: ProtocolTableSpec,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const monitorIds = splitCsvParam(params.get("monitorIds"));
  const cutoff = windowCutoffMs(46);

  const sql = `
    SELECT
      intDiv(cronTimestamp, 900000) * 900000 AS bucketMs,
      monitorId,
      countIf(requestStatus = 'degraded') AS degraded,
      countIf(requestStatus = 'error') AS error
    FROM ${spec.table}
    WHERE ${monitorIdsPredicate(spec, monitorIds)}
      AND cronTimestamp >= ${cutoff}
      AND (requestStatus = 'degraded' OR requestStatus = 'error')
    GROUP BY bucketMs, monitorId
    ORDER BY bucketMs DESC
  `;
  const res = await client.queryJson(sql);
  const rows = coerceNumericFields(res.data, [
    ...STATUS_NUMERIC_COLS,
    "bucketMs",
  ]).map((r) => {
    const ms = Number(r.bucketMs);
    const d = new Date(Number.isFinite(ms) ? ms : Date.now());
    const day = d.toISOString().slice(0, 10);
    const bucket = d.getUTCHours() * 4 + Math.floor(d.getUTCMinutes() / 15);
    return {
      day,
      bucket,
      monitorId: r.monitorId,
      degraded: r.degraded ?? 0,
      error: r.error ?? 0,
    };
  });
  return wrapResponse(res, rows);
}

/**
 * Overall uptime rollup (`uptime_7d`, `uptime_30d`, `uptime_90d`).
 */
export async function queryProtocolUptime(
  client: CpCatHttpClient,
  spec: ProtocolTableSpec,
  days: number,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const monitorId = params.get("monitorId") ?? "";
  const cutoff = windowCutoffMs(days);

  const sql = `
    SELECT
      count() AS count,
      countIf(requestStatus = 'success') AS ok,
      countIf(requestStatus = 'degraded') AS degraded,
      countIf(requestStatus = 'error') AS error
    FROM ${spec.table}
    WHERE ${monitorIdPredicate(spec, monitorId)}
      AND cronTimestamp >= ${cutoff}
  `;
  const res = await client.queryJson(sql);
  return wrapResponse(res, coerceNumericFields(res.data, STATUS_NUMERIC_COLS));
}

export async function queryFrozenBad15mBackfill(
  client: CpCatHttpClient,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const monitorIds = splitCsvParam(params.get("monitorIds"));
  if (monitorIds.length === 0) {
    return {
      meta: [],
      data: [],
      rows: 0,
      statistics: { elapsed: 0, rows_read: 0, bytes_read: 0 },
    };
  }
  const list = monitorIds.map((id) => `'${id.replace(/'/g, "\\'")}'`).join(", ");
  const sql = `
    SELECT month, monitorId, measure, day, bucket, degraded, error
    FROM frozen_bad_15m_backfill__v0
    WHERE monitorId IN (${list})
  `;
  const res = await client.queryJson(sql);
  return wrapResponse(res, coerceNumericFields(res.data, STATUS_NUMERIC_COLS));
}
