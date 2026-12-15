import { db } from "@openstatus/db";
import { flyServer } from "@openstatus/health-fly";
import { healthRoute } from "@openstatus/health-hono";
import { tinybirdProbe } from "@openstatus/health-tinybird";
import { tursoProbe } from "@openstatus/health-turso";
import { unkeyProbe } from "@openstatus/health-unkey";
import { upstashProbe } from "@openstatus/health-upstash";
import { TINYBIRD_DEFAULT_URL, isTinybirdNoop } from "@openstatus/tinybird";
import { resolveCpCatRedisUrl } from "@openstatus/upstash";
import type { RequestIdVariables } from "hono/request-id";

import { env } from "@/env";
import { redis } from "@/libs/clients";

const cpcatAnalyticsUrl =
  process.env.CPCAT_ANALYTICS_URL || process.env.CPCAT_URL || "";
const cpcatRedisUrl = resolveCpCatRedisUrl();

const analyticsProbe = cpcatAnalyticsUrl
  ? {
      name: "cpcat-analytics",
      critical: false,
      run: async (signal: AbortSignal) => {
        const res = await fetch(`${cpcatAnalyticsUrl.replace(/\/+$/, "")}/livez`, {
          signal,
        });
        if (!res.ok) throw new Error(`cpcat /livez returned ${res.status}`);
      },
    }
  : tinybirdProbe({
      baseUrl: env.TINYBIRD_URL || TINYBIRD_DEFAULT_URL,
      skip: () => isTinybirdNoop(env.TINYBIRD_NOOP),
    });

const kvProbe = cpcatRedisUrl
  ? [
      {
        name: "cpcat-kv",
        critical: false,
        run: async () => {
          const pong = await redis.ping();
          if (pong !== "PONG") throw new Error(`unexpected PING reply: ${pong}`);
        },
      },
    ]
  : env.UPSTASH_REDIS_REST_URL
    ? [
        upstashProbe({
          url: env.UPSTASH_REDIS_REST_URL,
          token: env.UPSTASH_REDIS_REST_TOKEN,
        }),
      ]
    : [];

// Kept at `/ping`: Fly's http check, the Dockerfile healthcheck and the public
// openstatus monitor all poll it. `deadlineMs` stays under Fly's 5s timeout.
export const pingRoute = healthRoute<{ Variables: RequestIdVariables }>({
  path: "/ping",
  deadlineMs: 15_000,
  probes: [tursoProbe({ client: db.$client }), analyticsProbe, unkeyProbe(), ...kvProbe],
  extend: (_report, c) => ({
    server: flyServer(),
    requestId: c.get("requestId"),
  }),
});
