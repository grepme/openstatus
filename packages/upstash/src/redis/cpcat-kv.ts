import net from "node:net";

type RespValue = string | number | null | RespValue[];

function encodeRespCommand(args: readonly string[]): Buffer {
  const parts: Buffer[] = [Buffer.from(`*${args.length}\r\n`, "utf8")];
  for (const arg of args) {
    const buf = Buffer.from(arg, "utf8");
    parts.push(Buffer.from(`$${buf.length}\r\n`, "utf8"), buf, Buffer.from("\r\n", "utf8"));
  }
  return Buffer.concat(parts);
}

function parseResp(
  buf: Buffer,
  offset = 0,
): { value: RespValue; nextOffset: number } | null {
  if (offset >= buf.length) return null;
  const prefix = buf[offset];
  const crlf = buf.indexOf("\r\n", offset);
  if (crlf === -1) return null;

  if (prefix === 43 /* + */) {
    return {
      value: buf.subarray(offset + 1, crlf).toString("utf8"),
      nextOffset: crlf + 2,
    };
  }
  if (prefix === 45 /* - */) {
    throw new Error(buf.subarray(offset + 1, crlf).toString("utf8"));
  }
  if (prefix === 58 /* : */) {
    return {
      value: Number(buf.subarray(offset + 1, crlf).toString("utf8")),
      nextOffset: crlf + 2,
    };
  }
  if (prefix === 36 /* $ */) {
    const len = Number(buf.subarray(offset + 1, crlf).toString("utf8"));
    if (len < 0) return { value: null, nextOffset: crlf + 2 };
    const end = crlf + 2 + len;
    if (buf.length < end + 2) return null;
    return {
      value: buf.subarray(crlf + 2, end).toString("utf8"),
      nextOffset: end + 2,
    };
  }
  if (prefix === 42 /* * */) {
    const count = Number(buf.subarray(offset + 1, crlf).toString("utf8"));
    if (count < 0) return { value: null, nextOffset: crlf + 2 };
    const items: RespValue[] = [];
    let cursor = crlf + 2;
    for (let i = 0; i < count; i++) {
      const parsed = parseResp(buf, cursor);
      if (!parsed) return null;
      items.push(parsed.value);
      cursor = parsed.nextOffset;
    }
    return { value: items, nextOffset: cursor };
  }
  throw new Error(`Unexpected RESP prefix byte: ${prefix}`);
}

function parseValue<T>(raw: RespValue): T | null {
  if (raw === null || raw === undefined) return null;
  if (typeof raw !== "string") return raw as unknown as T;
  try {
    return JSON.parse(raw) as T;
  } catch {
    return raw as unknown as T;
  }
}

function serializeValue(value: unknown): string {
  return typeof value === "string" ? value : JSON.stringify(value);
}

/**
 * Lightweight RESP2 TCP client speaking directly to CpCat's built-in KV server
 * (`--kv-port 6379`). Implements the `@upstash/redis` surface used by OpenStatus
 * so zero external Redis/Upstash SaaS is required.
 */
export class CpCatKvRedis {
  private readonly host: string;
  private readonly port: number;
  private readonly password: string | null;

  constructor(redisUrl: string) {
    const u = new URL(redisUrl);
    this.host = u.hostname || "127.0.0.1";
    this.port = u.port ? Number(u.port) : 6379;
    this.password = u.password ? decodeURIComponent(u.password) : null;
  }

  private sendCommand(args: readonly string[]): Promise<RespValue> {
    return new Promise((resolve, reject) => {
      const socket = net.createConnection({ host: this.host, port: this.port });
      let buffer: Buffer = Buffer.alloc(0);
      let authed = !this.password;
      let settled = false;

      const finish = (err: Error | null, val?: RespValue) => {
        if (settled) return;
        settled = true;
        socket.destroy();
        if (err) reject(err);
        else resolve(val ?? null);
      };

      socket.setTimeout(5000, () => finish(new Error("CpCat KV socket timeout")));
      socket.on("error", (err) => finish(err));

      socket.on("connect", () => {
        if (this.password) {
          socket.write(encodeRespCommand(["AUTH", this.password]));
        }
        socket.write(encodeRespCommand(args));
      });

      socket.on("data", (chunk: Buffer) => {
        buffer = Buffer.concat([buffer, chunk]);
        try {
          let offset = 0;
          if (!authed) {
            const authRes = parseResp(buffer, offset);
            if (!authRes) return;
            authed = true;
            offset = authRes.nextOffset;
          }
          const res = parseResp(buffer, offset);
          if (!res) return;
          finish(null, res.value);
        } catch (err) {
          finish(err instanceof Error ? err : new Error(String(err)));
        }
      });
    });
  }

  async ping(): Promise<string> {
    const res = await this.sendCommand(["PING"]);
    return String(res ?? "PONG");
  }

  async get<T = string>(key: string): Promise<T | null> {
    const res = await this.sendCommand(["GET", key]);
    return parseValue<T>(res);
  }

  async set(
    key: string,
    value: unknown,
    opts?: { ex?: number; px?: number; nx?: boolean; xx?: boolean },
  ): Promise<"OK" | null> {
    const args = ["SET", key, serializeValue(value)];
    if (opts?.ex !== undefined) args.push("EX", String(Math.max(1, Math.trunc(opts.ex))));
    if (opts?.px !== undefined) args.push("PX", String(Math.max(1, Math.trunc(opts.px))));
    if (opts?.nx) args.push("NX");
    if (opts?.xx) args.push("XX");
    const res = await this.sendCommand(args);
    return res === "OK" ? "OK" : null;
  }

  async del(...keys: string[]): Promise<number> {
    if (keys.length === 0) return 0;
    const res = await this.sendCommand(["DEL", ...keys]);
    return Number(res ?? 0);
  }

  async incr(key: string): Promise<number> {
    const res = await this.sendCommand(["INCR", key]);
    return Number(res ?? 0);
  }

  async expire(key: string, seconds: number): Promise<number> {
    const res = await this.sendCommand([
      "EXPIRE",
      key,
      String(Math.max(1, Math.trunc(seconds))),
    ]);
    return Number(res ?? 0);
  }

  async ttl(key: string): Promise<number> {
    const res = await this.sendCommand(["TTL", key]);
    return Number(res ?? -2);
  }

  async sadd(key: string, ...members: string[]): Promise<number> {
    if (members.length === 0) return 0;
    const res = await this.sendCommand(["SADD", key, ...members]);
    return Number(res ?? 0);
  }

  async scard(key: string): Promise<number> {
    const res = await this.sendCommand(["SCARD", key]);
    return Number(res ?? 0);
  }

  async sismember(key: string, member: string): Promise<number> {
    const res = await this.sendCommand(["SISMEMBER", key, member]);
    return Number(res ?? 0);
  }

  async smembers<T = string[]>(key: string): Promise<T> {
    const res = await this.sendCommand(["SMEMBERS", key]);
    return (Array.isArray(res) ? res : []) as unknown as T;
  }

  async hget<T = string>(key: string, field: string): Promise<T | null> {
    const res = await this.sendCommand(["HGET", key, field]);
    return parseValue<T>(res);
  }

  async hset(key: string, kv: Record<string, unknown>): Promise<number> {
    const args = ["HSET", key];
    for (const [k, v] of Object.entries(kv)) {
      args.push(k, serializeValue(v));
    }
    const res = await this.sendCommand(args);
    return Number(res ?? 0);
  }

  async hdel(key: string, ...fields: string[]): Promise<number> {
    if (fields.length === 0) return 0;
    const res = await this.sendCommand(["HDEL", key, ...fields]);
    return Number(res ?? 0);
  }

  /**
   * Executes OpenStatus's two rate-limit/distinct-set helper scripts natively
   * using standard RESP commands against CpCat KV (no Lua runtime needed).
   */
  async eval<TArgs extends unknown[], TResult = unknown>(
    script: string,
    keys: string[],
    args: TArgs,
  ): Promise<TResult> {
    if (script.includes("INCR") && script.includes("EXPIRE")) {
      const ttl = Number(args[0] ?? 60);
      const counts: number[] = [];
      for (const k of keys) {
        const count = await this.incr(k);
        if (count === 1) {
          await this.expire(k, ttl);
        }
        counts.push(count);
      }
      return counts as unknown as TResult;
    }
    if (script.includes("SADD") && script.includes("SCARD")) {
      const key = keys[0] ?? "";
      const member = String(args[0] ?? "");
      const ttl = Number(args[1] ?? 60);
      const max = Number(args[2] ?? 100);
      let size = await this.scard(key);
      if (size >= max && (await this.sismember(key, member)) === 0) {
        return (max + 1) as unknown as TResult;
      }
      const added = await this.sadd(key, member);
      size = await this.scard(key);
      if (added === 1 && size === 1) {
        await this.expire(key, ttl);
      }
      return size as unknown as TResult;
    }
    if (script.includes("SCARD")) {
      const key = keys[0] ?? "";
      return (await this.scard(key)) as unknown as TResult;
    }
    throw new Error(`CpCatKvRedis.eval: unsupported Lua script`);
  }
}

export function resolveCpCatRedisUrl(): string | null {
  const env: Record<string, string | undefined> = process.env;
  if (env.CPCAT_REDIS_URL) return env.CPCAT_REDIS_URL;
  if (env.UPSTASH_REDIS_REST_URL?.startsWith("redis://")) {
    return env.UPSTASH_REDIS_REST_URL;
  }
  return null;
}
