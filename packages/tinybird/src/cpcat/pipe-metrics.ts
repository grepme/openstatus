import type { CpCatHttpClient, CpCatJsonResponse } from "./http";
import {
  coerceNumericFields,
  monitorIdPredicate,
  monitorIdsPredicate,
  type ProtocolTableSpec,
  regionsPredicate,
  splitCsvParam,
  sqlInt,
  windowCutoffMs,
  workspaceIdPredicate,
} from "./sql-builder";

const METRICS_NUMERIC_COLS = [
  "p50Latency",
  "p75Latency",
  "p90Latency",
  "p95Latency",
  "p99Latency",
  "count",
  "success",
  "degraded",
  "error",
  "ok",
  "lastTimestamp",
  "timestamp",
  "totalPings",
  "successfulPings",
  "failedPings",
  "degradedPings",
];

function wrapResponse(
  res: CpCatJsonResponse,
  data: Record<string, unknown>[],
): CpCatJsonResponse {
  return { ...res, data, rows: data.length };
}

export async function queryProtocolMetrics(
  client: CpCatHttpClient,
  spec: ProtocolTableSpec,
  days: number,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const monitorId = params.get("monitorId") ?? "";
  const reg = regionsPredicate(params);
  const now = Date.now();
  const curStart = now - days * 86_400_000;
  const prevStart = now - days * 2 * 86_400_000;

  const curSql = `
    SELECT
      round(quantile(0.50)(latency)) AS p50Latency,
      round(quantile(0.75)(latency)) AS p75Latency,
      round(quantile(0.90)(latency)) AS p90Latency,
      round(quantile(0.95)(latency)) AS p95Latency,
      round(quantile(0.99)(latency)) AS p99Latency,
      count() AS count,
      countIf(requestStatus = 'success') AS success,
      countIf(requestStatus = 'degraded') AS degraded,
      countIf(requestStatus = 'error') AS error,
      max(cronTimestamp) AS lastTimestamp
    FROM ${spec.table}
    WHERE ${monitorIdPredicate(spec, monitorId)}
      AND cronTimestamp >= ${curStart}${reg}
  `;
  const prevSql = `
    SELECT
      round(quantile(0.50)(latency)) AS p50Latency,
      round(quantile(0.75)(latency)) AS p75Latency,
      round(quantile(0.90)(latency)) AS p90Latency,
      round(quantile(0.95)(latency)) AS p95Latency,
      round(quantile(0.99)(latency)) AS p99Latency,
      count() AS count,
      countIf(requestStatus = 'success') AS success,
      countIf(requestStatus = 'degraded') AS degraded,
      countIf(requestStatus = 'error') AS error,
      NULL AS lastTimestamp
    FROM ${spec.table}
    WHERE ${monitorIdPredicate(spec, monitorId)}
      AND cronTimestamp >= ${prevStart}
      AND cronTimestamp < ${curStart}${reg}
  `;

  const [cur, prev] = await Promise.all([
    client.queryJson(curSql),
    client.queryJson(prevSql),
  ]);
  const rows = coerceNumericFields(
    [...cur.data, ...prev.data],
    METRICS_NUMERIC_COLS,
  ).map((r) => ({
    ...r,
    lastTimestamp:
      r.lastTimestamp === 0 || r.lastTimestamp === undefined
        ? null
        : r.lastTimestamp,
  }));
  return wrapResponse(cur, rows);
}

export async function queryProtocolMetricsByInterval(
  client: CpCatHttpClient,
  spec: ProtocolTableSpec,
  days: number,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const monitorId = params.get("monitorId") ?? "";
  const intervalMin = Math.max(1, Number(sqlInt(params.get("interval") ?? "30", 30)));
  const bucketMs = intervalMin * 60_000;
  const reg = regionsPredicate(params);
  const cutoff = windowCutoffMs(days);

  const sql = `
    SELECT
      region,
      intDiv(cronTimestamp, ${bucketMs}) * ${bucketMs} AS timestamp,
      round(quantile(0.50)(latency)) AS p50Latency,
      round(quantile(0.75)(latency)) AS p75Latency,
      round(quantile(0.90)(latency)) AS p90Latency,
      round(quantile(0.95)(latency)) AS p95Latency,
      round(quantile(0.99)(latency)) AS p99Latency
    FROM ${spec.table}
    WHERE ${monitorIdPredicate(spec, monitorId)}
      AND cronTimestamp >= ${cutoff}${reg}
    GROUP BY region, timestamp
    ORDER BY timestamp DESC
  `;
  const res = await client.queryJson(sql);
  return wrapResponse(res, coerceNumericFields(res.data, METRICS_NUMERIC_COLS));
}

export async function queryProtocolMetricsLatency(
  client: CpCatHttpClient,
  spec: ProtocolTableSpec,
  days: number,
  params: URLSearchParams,
  multi: boolean,
): Promise<CpCatJsonResponse> {
  const intervalMin = Math.max(
    1,
    Number(sqlInt(params.get("interval") ?? (days <= 1 ? "30" : days <= 7 ? "180" : "720"), 30)),
  );
  const bucketMs = intervalMin * 60_000;
  const reg = regionsPredicate(params);
  const cutoff = windowCutoffMs(days);

  const whereMonitor = multi
    ? monitorIdsPredicate(spec, splitCsvParam(params.get("monitorIds")))
    : monitorIdPredicate(spec, params.get("monitorId") ?? "");

  const selectMonitor = multi ? "monitorId," : "";
  const groupMonitor = multi ? "monitorId," : "";

  const sql = `
    SELECT
      ${selectMonitor}
      intDiv(cronTimestamp, ${bucketMs}) * ${bucketMs} AS timestamp,
      round(quantile(0.50)(latency)) AS p50Latency,
      round(quantile(0.75)(latency)) AS p75Latency,
      round(quantile(0.90)(latency)) AS p90Latency,
      round(quantile(0.95)(latency)) AS p95Latency,
      round(quantile(0.99)(latency)) AS p99Latency
    FROM ${spec.table}
    WHERE ${whereMonitor}
      AND cronTimestamp >= ${cutoff}${reg}
    GROUP BY ${groupMonitor} timestamp
    ORDER BY timestamp DESC
  `;
  const res = await client.queryJson(sql);
  return wrapResponse(res, coerceNumericFields(res.data, METRICS_NUMERIC_COLS));
}

export async function queryProtocolMetricsByRegion(
  client: CpCatHttpClient,
  spec: ProtocolTableSpec,
  days: number,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const monitorId = params.get("monitorId") ?? "";
  const reg = regionsPredicate(params);
  const cutoff = windowCutoffMs(days);

  const sql = `
    SELECT
      region,
      count() AS count,
      countIf(requestStatus = 'success') AS ok,
      countIf(requestStatus = 'success') AS success,
      countIf(requestStatus = 'degraded') AS degraded,
      countIf(requestStatus = 'error') AS error,
      round(quantile(0.50)(latency)) AS p50Latency,
      round(quantile(0.75)(latency)) AS p75Latency,
      round(quantile(0.90)(latency)) AS p90Latency,
      round(quantile(0.95)(latency)) AS p95Latency,
      round(quantile(0.99)(latency)) AS p99Latency
    FROM ${spec.table}
    WHERE ${monitorIdPredicate(spec, monitorId)}
      AND cronTimestamp >= ${cutoff}${reg}
    GROUP BY region
    ORDER BY region ASC
  `;
  const res = await client.queryJson(sql);
  return wrapResponse(res, coerceNumericFields(res.data, METRICS_NUMERIC_COLS));
}

export async function queryProtocolMetricsGlobal(
  client: CpCatHttpClient,
  spec: ProtocolTableSpec,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const monitorId = params.get("monitorId") ?? "";
  const cutoff = windowCutoffMs(1);
  const sql = `
    SELECT
      region,
      round(quantile(0.50)(latency)) AS p50Latency,
      round(quantile(0.75)(latency)) AS p75Latency,
      round(quantile(0.90)(latency)) AS p90Latency,
      round(quantile(0.95)(latency)) AS p95Latency,
      round(quantile(0.99)(latency)) AS p99Latency,
      count() AS count,
      countIf(requestStatus = 'success') AS ok
    FROM ${spec.table}
    WHERE ${monitorIdPredicate(spec, monitorId)}
      AND cronTimestamp >= ${cutoff}
    GROUP BY region
  `;
  const res = await client.queryJson(sql);
  return wrapResponse(res, coerceNumericFields(res.data, METRICS_NUMERIC_COLS));
}

export async function queryProtocolWorkspace30d(
  client: CpCatHttpClient,
  spec: ProtocolTableSpec,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const workspaceId = params.get("workspaceId") ?? "";
  const cutoff = windowCutoffMs(30);
  const sql = `
    SELECT
      monitorId,
      count() AS count,
      countIf(requestStatus = 'success') AS ok,
      countIf(requestStatus = 'error') AS error,
      countIf(requestStatus = 'degraded') AS degraded,
      round(quantile(0.95)(latency)) AS p95Latency
    FROM ${spec.table}
    WHERE ${workspaceIdPredicate(spec, workspaceId)}
      AND cronTimestamp >= ${cutoff}
    GROUP BY monitorId
  `;
  const res = await client.queryJson(sql);
  return wrapResponse(res, coerceNumericFields(res.data, METRICS_NUMERIC_COLS));
}

export async function queryHttpTimingPhases(
  client: CpCatHttpClient,
  days: number,
  params: URLSearchParams,
): Promise<CpCatJsonResponse> {
  const monitorId = params.get("monitorId") ?? "";
  const reg = regionsPredicate(params);
  const cutoff = windowCutoffMs(days);
  const bucketMs = days <= 14 ? 3_600_000 : 86_400_000;

  const sql = `
    SELECT
      intDiv(cronTimestamp, ${bucketMs}) * ${bucketMs} AS timestamp,
      timing
    FROM ping_response__v8
    WHERE monitorId = '${monitorId.replace(/'/g, "\\'")}'
      AND cronTimestamp >= ${cutoff}
      AND timing IS NOT NULL${reg}
    ORDER BY timestamp ASC
    LIMIT 10000
  `;
  const res = await client.queryJson<{ timestamp: number | string; timing: string }>(sql);
  // Aggregate timing phase percentiles in JS from the raw JSON timing column
  const buckets = new Map<
    number,
    { dns: number[]; connect: number[]; tls: number[]; ttfb: number[]; transfer: number[] }
  >();
  for (const row of res.data) {
    const ts = Number(row.timestamp);
    if (!Number.isFinite(ts) || !row.timing) continue;
    try {
      const t = JSON.parse(row.timing) as Record<string, number>;
      const dns = Math.max(0, (t.dnsDone ?? 0) - (t.dnsStart ?? 0));
      const connect = Math.max(0, (t.connectDone ?? 0) - (t.connectStart ?? 0));
      const tls = Math.max(0, (t.tlsHandshakeDone ?? 0) - (t.tlsHandshakeStart ?? 0));
      const ttfb = Math.max(0, (t.firstByteDone ?? 0) - (t.firstByteStart ?? 0));
      const transfer = Math.max(0, (t.transferDone ?? 0) - (t.transferStart ?? 0));
      let b = buckets.get(ts);
      if (!b) {
        b = { dns: [], connect: [], tls: [], ttfb: [], transfer: [] };
        buckets.set(ts, b);
      }
      b.dns.push(dns);
      b.connect.push(connect);
      b.tls.push(tls);
      b.ttfb.push(ttfb);
      b.transfer.push(transfer);
    } catch {
      // ignore malformed timing JSON
    }
  }
  const pct = (arr: number[], p: number): number => {
    if (arr.length === 0) return 0;
    const sorted = [...arr].sort((a, b) => a - b);
    const idx = Math.min(sorted.length - 1, Math.floor(sorted.length * p));
    return Math.round(sorted[idx] ?? 0);
  };
  const out = [...buckets.entries()]
    .sort((a, b) => a[0] - b[0])
    .map(([ts, b]) => ({
      h: new Date(ts).toISOString().replace("T", " ").slice(0, 19),
      timestamp: ts,
      p50Dns: pct(b.dns, 0.5),
      p50Ttfb: pct(b.ttfb, 0.5),
      p50Transfer: pct(b.transfer, 0.5),
      p50Connect: pct(b.connect, 0.5),
      p50Tls: pct(b.tls, 0.5),
      p75Dns: pct(b.dns, 0.75),
      p75Ttfb: pct(b.ttfb, 0.75),
      p75Transfer: pct(b.transfer, 0.75),
      p75Connect: pct(b.connect, 0.75),
      p75Tls: pct(b.tls, 0.75),
      p90Dns: pct(b.dns, 0.9),
      p90Ttfb: pct(b.ttfb, 0.9),
      p90Transfer: pct(b.transfer, 0.9),
      p90Connect: pct(b.connect, 0.9),
      p90Tls: pct(b.tls, 0.9),
      p95Dns: pct(b.dns, 0.95),
      p95Ttfb: pct(b.ttfb, 0.95),
      p95Transfer: pct(b.transfer, 0.95),
      p95Connect: pct(b.connect, 0.95),
      p95Tls: pct(b.tls, 0.95),
      p99Dns: pct(b.dns, 0.99),
      p99Ttfb: pct(b.ttfb, 0.99),
      p99Transfer: pct(b.transfer, 0.99),
      p99Connect: pct(b.connect, 0.99),
      p99Tls: pct(b.tls, 0.99),
    }));
  return wrapResponse(res, out);
}
