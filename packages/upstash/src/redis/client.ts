import { Redis as UpstashRedis } from "@upstash/redis";
import { CpCatKvRedis, resolveCpCatRedisUrl } from "./cpcat-kv";

function createRedisClient(): UpstashRedis {
  const cpcatUrl = resolveCpCatRedisUrl();
  if (cpcatUrl) {
    return new CpCatKvRedis(cpcatUrl) as unknown as UpstashRedis;
  }
  return UpstashRedis.fromEnv();
}

export class Redis extends UpstashRedis {
  static override fromEnv(): UpstashRedis {
    return createRedisClient();
  }
}

export const redis: UpstashRedis = createRedisClient();
