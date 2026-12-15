import { TinybirdHttpError } from "../fetch";

export interface CpCatJsonResponse<T = Record<string, unknown>> {
  meta: Array<{ name: string; type: string }>;
  data: T[];
  rows: number;
  statistics: {
    elapsed: number;
    rows_read: number;
    bytes_read: number;
  };
}

const VALID_IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;

export class CpCatHttpClient {
  private readonly baseUrl: string;
  private readonly token: string;

  constructor(baseUrl: string, token: string) {
    this.baseUrl = baseUrl.replace(/\/+$/, "");
    this.token = token;
  }

  private headers(contentType?: string): Record<string, string> {
    const h: Record<string, string> = {};
    if (this.token) {
      h.Authorization = `Bearer ${this.token}`;
    }
    if (contentType) {
      h["Content-Type"] = contentType;
    }
    return h;
  }

  async exec(sql: string): Promise<string> {
    const res = await fetch(`${this.baseUrl}/`, {
      method: "POST",
      headers: this.headers("text/plain; charset=utf-8"),
      body: sql,
    });
    const text = await res.text();
    if (!res.ok) {
      throw new TinybirdHttpError(
        res.status,
        `CpCat exec failed (${res.status}): ${text.slice(0, 300)}`,
      );
    }
    return text;
  }

  async queryJson<T = Record<string, unknown>>(
    sql: string,
  ): Promise<CpCatJsonResponse<T>> {
    const queryWithFormat = /\bFORMAT\s+\w+\s*;?\s*$/i.test(sql)
      ? sql
      : `${sql}\nFORMAT JSON`;
    const res = await fetch(`${this.baseUrl}/`, {
      method: "POST",
      headers: this.headers("text/plain; charset=utf-8"),
      body: queryWithFormat,
    });
    const text = await res.text();
    if (!res.ok) {
      throw new TinybirdHttpError(
        res.status,
        `CpCat query failed (${res.status}): ${text.slice(0, 300)}`,
      );
    }
    if (!text.trim()) {
      return {
        meta: [],
        data: [],
        rows: 0,
        statistics: { elapsed: 0, rows_read: 0, bytes_read: 0 },
      };
    }
    const parsed = JSON.parse(text) as Partial<CpCatJsonResponse<T>>;
    const data = Array.isArray(parsed.data) ? parsed.data : [];
    return {
      meta: Array.isArray(parsed.meta) ? parsed.meta : [],
      data,
      rows: typeof parsed.rows === "number" ? parsed.rows : data.length,
      statistics: parsed.statistics ?? {
        elapsed: 0,
        rows_read: data.length,
        bytes_read: 0,
      },
    };
  }

  async ingestNdjson(
    datasource: string,
    ndjsonBody: string,
  ): Promise<{ successful_rows: number; quarantined_rows: number }> {
    if (!VALID_IDENT_RE.test(datasource)) {
      throw new TinybirdHttpError(400, `Invalid datasource name: ${datasource}`);
    }
    const trimmed = ndjsonBody.trim();
    if (!trimmed) {
      return { successful_rows: 0, quarantined_rows: 0 };
    }
    const rowCount = trimmed.split("\n").filter((l) => l.trim().length > 0).length;
    const query = encodeURIComponent(
      `INSERT INTO ${datasource} FORMAT JSONEachRow`,
    );
    const res = await fetch(`${this.baseUrl}/?query=${query}`, {
      method: "POST",
      headers: this.headers("application/x-ndjson"),
      body: `${trimmed}\n`,
    });
    if (!res.ok) {
      const text = await res.text().catch(() => "");
      throw new TinybirdHttpError(
        res.status,
        `CpCat ingest into ${datasource} failed (${res.status}): ${text.slice(0, 300)}`,
      );
    }
    return { successful_rows: rowCount, quarantined_rows: 0 };
  }
}
