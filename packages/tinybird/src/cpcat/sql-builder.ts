export type MonitorProtocol = "http" | "tcp" | "dns" | "grpc" | "icmp";

export interface ProtocolTableSpec {
  readonly protocol: MonitorProtocol;
  readonly table: string;
  readonly monitorIdIsString: boolean;
  readonly workspaceIdIsString: boolean;
  readonly hasStatusCode: boolean;
  readonly hasUrl: boolean;
  readonly hasTiming: boolean;
  readonly hasMessage: boolean;
  readonly hasErrorMessage: boolean;
  readonly hasBody: boolean;
  readonly hasHeaders: boolean;
  readonly hasAssertions: boolean;
  readonly hasRecords: boolean;
  readonly hasServingStatus: boolean;
  readonly hasGrpcCode: boolean;
  readonly hasService: boolean;
  readonly hasIcmpPackets: boolean;
}

export const PROTOCOL_SPECS: Readonly<Record<MonitorProtocol, ProtocolTableSpec>> =
  {
    http: {
      protocol: "http",
      table: "ping_response__v8",
      monitorIdIsString: true,
      workspaceIdIsString: true,
      hasStatusCode: true,
      hasUrl: true,
      hasTiming: true,
      hasMessage: true,
      hasErrorMessage: false,
      hasBody: true,
      hasHeaders: true,
      hasAssertions: true,
      hasRecords: false,
      hasServingStatus: false,
      hasGrpcCode: false,
      hasService: false,
      hasIcmpPackets: false,
    },
    tcp: {
      protocol: "tcp",
      table: "tcp_response__v0",
      monitorIdIsString: false,
      workspaceIdIsString: false,
      hasStatusCode: false,
      hasUrl: false,
      hasTiming: true,
      hasMessage: false,
      hasErrorMessage: true,
      hasBody: false,
      hasHeaders: false,
      hasAssertions: false,
      hasRecords: false,
      hasServingStatus: false,
      hasGrpcCode: false,
      hasService: false,
      hasIcmpPackets: false,
    },
    dns: {
      protocol: "dns",
      table: "dns_response__v0",
      monitorIdIsString: false,
      workspaceIdIsString: false,
      hasStatusCode: false,
      hasUrl: false,
      hasTiming: false,
      hasMessage: false,
      hasErrorMessage: true,
      hasBody: false,
      hasHeaders: false,
      hasAssertions: true,
      hasRecords: true,
      hasServingStatus: false,
      hasGrpcCode: false,
      hasService: false,
      hasIcmpPackets: false,
    },
    grpc: {
      protocol: "grpc",
      table: "grpc_response__v0",
      monitorIdIsString: false,
      workspaceIdIsString: false,
      hasStatusCode: false,
      hasUrl: false,
      hasTiming: true,
      hasMessage: false,
      hasErrorMessage: true,
      hasBody: false,
      hasHeaders: false,
      hasAssertions: false,
      hasRecords: false,
      hasServingStatus: true,
      hasGrpcCode: true,
      hasService: true,
      hasIcmpPackets: false,
    },
    icmp: {
      protocol: "icmp",
      table: "icmp_response__v0",
      monitorIdIsString: false,
      workspaceIdIsString: false,
      hasStatusCode: false,
      hasUrl: false,
      hasTiming: true,
      hasMessage: false,
      hasErrorMessage: true,
      hasBody: false,
      hasHeaders: false,
      hasAssertions: false,
      hasRecords: false,
      hasServingStatus: false,
      hasGrpcCode: false,
      hasService: false,
      hasIcmpPackets: true,
    },
  };

export function sqlString(value: string): string {
  const escaped = value.replace(/\\/g, "\\\\").replace(/'/g, "\\'");
  return `'${escaped}'`;
}

export function sqlInt(value: string | number, fallback = 0): string {
  const n = typeof value === "number" ? value : Number(value);
  if (!Number.isFinite(n)) return String(fallback);
  return String(Math.trunc(n));
}

export function splitCsvParam(raw: string | null | undefined): string[] {
  if (!raw) return [];
  return raw
    .split(",")
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
}

export function sqlStringList(values: readonly string[]): string {
  return `(${values.map(sqlString).join(", ")})`;
}

export function sqlIntList(values: readonly string[]): string {
  return `(${values.map((v) => sqlInt(v)).join(", ")})`;
}

export function monitorIdPredicate(
  spec: ProtocolTableSpec,
  monitorId: string,
): string {
  return spec.monitorIdIsString
    ? `monitorId = ${sqlString(monitorId)}`
    : `monitorId = ${sqlInt(monitorId)}`;
}

export function monitorIdsPredicate(
  spec: ProtocolTableSpec,
  monitorIds: readonly string[],
): string {
  if (monitorIds.length === 0) return "1 = 0";
  return spec.monitorIdIsString
    ? `monitorId IN ${sqlStringList(monitorIds)}`
    : `monitorId IN ${sqlIntList(monitorIds)}`;
}

export function workspaceIdPredicate(
  spec: ProtocolTableSpec,
  workspaceId: string,
): string {
  return spec.workspaceIdIsString
    ? `workspaceId = ${sqlString(workspaceId)}`
    : `workspaceId = ${sqlInt(workspaceId)}`;
}

export function regionsPredicate(params: URLSearchParams): string {
  const regions = splitCsvParam(params.get("regions"));
  if (regions.length === 0) return "";
  return ` AND region IN ${sqlStringList(regions)}`;
}

export function windowCutoffMs(days: number): number {
  return Date.now() - days * 86_400_000;
}

/**
 * Coerce ClickHouse JSON stringified UInt64/Int64 values to JS numbers where
 * Zod expects integers/numbers.
 */
export function coerceNumericFields(
  rows: Record<string, unknown>[],
  numericKeys: readonly string[],
): Record<string, unknown>[] {
  if (numericKeys.length === 0) return rows;
  const keySet = new Set(numericKeys);
  return rows.map((row) => {
    const out: Record<string, unknown> = { ...row };
    for (const k of keySet) {
      const v = out[k];
      if (typeof v === "string" && v !== "" && /^-?\d+(\.\d+)?$/.test(v)) {
        const n = Number(v);
        if (Number.isFinite(n)) out[k] = n;
      } else if (typeof v === "number" && Number.isNaN(v)) {
        out[k] = null;
      }
    }
    return out;
  });
}
