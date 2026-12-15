import type { CpCatHttpClient } from "./http";

/**
 * ClickHouse HTTP DDL for OpenStatus analytics tables.
 *
 * Serves 1d/7d/14d/30d/45d/90d rollups, percentiles, uptime bars, and Logs View
 * queries directly from raw tables without materialized views.
 */
export const CPCAT_ANALYTICS_TABLES: ReadonlyArray<{
  readonly name: string;
  readonly ddl: string;
}> = [
  {
    name: "ping_response__v8",
    ddl: `CREATE TABLE IF NOT EXISTS ping_response__v8 (
      latency Int64,
      monitorId String,
      region String,
      statusCode Nullable(Int16),
      error Int8,
      timestamp Int64,
      url String,
      workspaceId String,
      cronTimestamp Int64,
      message Nullable(String),
      timing Nullable(String),
      headers Nullable(String),
      assertions Nullable(String),
      body Nullable(String),
      trigger Nullable(String),
      id Nullable(String),
      requestStatus Nullable(String),
      method String,
      attempts Int16
    ) CLUSTER BY (monitorId, cronTimestamp)`,
  },
  {
    name: "tcp_response__v0",
    ddl: `CREATE TABLE IF NOT EXISTS tcp_response__v0 (
      monitorId Int32,
      region String,
      timestamp Int64,
      cronTimestamp Int64,
      timing String,
      workspaceId Int32,
      latency Int64,
      errorMessage Nullable(String),
      error Int16,
      trigger Nullable(String),
      uri Nullable(String),
      id Nullable(String),
      requestStatus Nullable(String),
      attempts Int16
    ) CLUSTER BY (monitorId, cronTimestamp)`,
  },
  {
    name: "dns_response__v0",
    ddl: `CREATE TABLE IF NOT EXISTS dns_response__v0 (
      assertions String,
      cronTimestamp Int64,
      error Int16,
      errorMessage String,
      id String,
      latency Int16,
      monitorId Int32,
      records String,
      region String,
      requestStatus String,
      timestamp Int64,
      trigger String,
      uri String,
      workspaceId Int32,
      attempts Int16
    ) CLUSTER BY (monitorId, cronTimestamp)`,
  },
  {
    name: "grpc_response__v0",
    ddl: `CREATE TABLE IF NOT EXISTS grpc_response__v0 (
      monitorId Int32,
      region String,
      timestamp Int64,
      cronTimestamp Int64,
      timing String,
      workspaceId Int32,
      latency Int64,
      servingStatus Nullable(String),
      grpcCode Nullable(Int16),
      service Nullable(String),
      errorMessage Nullable(String),
      error Int16,
      trigger Nullable(String),
      uri Nullable(String),
      id Nullable(String),
      requestStatus Nullable(String),
      attempts Int16
    ) CLUSTER BY (monitorId, cronTimestamp)`,
  },
  {
    name: "icmp_response__v0",
    ddl: `CREATE TABLE IF NOT EXISTS icmp_response__v0 (
      monitorId Int32,
      region String,
      timestamp Int64,
      cronTimestamp Int64,
      timing String,
      workspaceId Int32,
      latency Int64,
      latencyMin Int64,
      latencyMax Int64,
      packetsSent UInt8,
      packetsReceived UInt8,
      errorMessage Nullable(String),
      error Int16,
      trigger Nullable(String),
      uri Nullable(String),
      id Nullable(String),
      requestStatus Nullable(String),
      attempts Int16
    ) CLUSTER BY (monitorId, cronTimestamp)`,
  },
  {
    name: "heartbeat_ping__v0",
    ddl: `CREATE TABLE IF NOT EXISTS heartbeat_ping__v0 (
      id String,
      timestamp Int64,
      monitorId Int32,
      workspaceId Int32,
      ip Nullable(String),
      method String,
      userAgent Nullable(String),
      headers Nullable(String),
      body Nullable(String),
      bodyTruncated Int8,
      kind String
    ) CLUSTER BY (monitorId, timestamp)`,
  },
  {
    name: "audit_log__v0",
    ddl: `CREATE TABLE IF NOT EXISTS audit_log__v0 (
      action String,
      actor String,
      id String,
      targets Nullable(String),
      metadata Nullable(String),
      timestamp Int64,
      version Int16
    ) CLUSTER BY (id, timestamp)`,
  },
  {
    name: "external_status__v1",
    ddl: `CREATE TABLE IF NOT EXISTS external_status__v1 (
      id String,
      indicator String,
      status String,
      status_message String,
      fetched_at Int64,
      updated_at Int64,
      time_zone String
    ) CLUSTER BY (id, fetched_at)`,
  },
  {
    name: "external_status_component__v0",
    ddl: `CREATE TABLE IF NOT EXISTS external_status_component__v0 (
      component_id String,
      external_service_id Int64,
      indicator String,
      status String,
      fetched_at Int64
    ) CLUSTER BY (component_id, fetched_at)`,
  },
  {
    name: "frozen_bad_15m_backfill__v0",
    ddl: `CREATE TABLE IF NOT EXISTS frozen_bad_15m_backfill__v0 (
      month String,
      monitorId String,
      measure String,
      day String,
      bucket UInt8,
      degraded UInt64,
      error UInt64,
      copiedAt String
    ) CLUSTER BY (monitorId, month)`,
  },
  {
    name: "check_response_http__v0",
    ddl: `CREATE TABLE IF NOT EXISTS check_response_http__v0 (
      body String,
      headers String,
      latency Int32,
      region String,
      requestId Int32,
      statusCode Int16,
      timestamp Int64,
      timing String,
      workspaceId Int32
    ) CLUSTER BY (requestId, timestamp)`,
  },
  {
    name: "check_response_dns__v0",
    ddl: `CREATE TABLE IF NOT EXISTS check_response_dns__v0 (
      assertions String,
      cronTimestamp Int64,
      error Int16,
      errorMessage String,
      id String,
      latency Int16,
      monitorId Int32,
      records String,
      region String,
      requestStatus String,
      timestamp Int64,
      trigger String,
      uri String,
      workspaceId Int32
    ) CLUSTER BY (monitorId, timestamp)`,
  },
  {
    name: "check_grpc_response__v0",
    ddl: `CREATE TABLE IF NOT EXISTS check_grpc_response__v0 (
      monitorId Int32,
      region String,
      timestamp Int64,
      cronTimestamp Int64,
      timing String,
      latency Int64,
      servingStatus Nullable(String),
      grpcCode Nullable(Int16),
      service Nullable(String),
      errorMessage Nullable(String),
      error Int16,
      trigger Nullable(String),
      uri Nullable(String),
      id Nullable(String),
      requestStatus Nullable(String),
      requestId Int64
    ) CLUSTER BY (requestId, timestamp)`,
  },
  {
    name: "check_icmp_response__v0",
    ddl: `CREATE TABLE IF NOT EXISTS check_icmp_response__v0 (
      monitorId Int32,
      region String,
      timestamp Int64,
      cronTimestamp Int64,
      timing String,
      latency Int64,
      latencyMin Int64,
      latencyMax Int64,
      packetsSent UInt8,
      packetsReceived UInt8,
      errorMessage Nullable(String),
      error Int16,
      trigger Nullable(String),
      uri Nullable(String),
      id Nullable(String),
      requestStatus Nullable(String),
      requestId Int64
    ) CLUSTER BY (requestId, timestamp)`,
  },
];

let schemaReadyPromise: Promise<void> | null = null;

/** Idempotently create all OpenStatus analytics tables in CpCat once per process. */
export function ensureCpCatAnalyticsSchema(
  client: CpCatHttpClient,
): Promise<void> {
  if (!schemaReadyPromise) {
    schemaReadyPromise = (async () => {
      for (const table of CPCAT_ANALYTICS_TABLES) {
        await client.exec(table.ddl);
      }
    })().catch((err) => {
      schemaReadyPromise = null;
      throw err;
    });
  }
  return schemaReadyPromise;
}
