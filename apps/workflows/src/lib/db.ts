import { createClient } from "@libsql/client";
import { db as primaryDbClient, schema } from "@openstatus/db";
import { drizzle } from "drizzle-orm/libsql";

import { env } from "../env";

const useDirectHttp =
  Boolean(process.env.CPCAT_URL || process.env.CPCAT_ANALYTICS_URL) ||
  process.env.LIBSQL_DISABLE_REPLICA === "true";

/**
 * The primary client, for the generic outbox runtime: claims and settles must
 * not read from the replica, which can be a minute behind.
 */
export { primaryDbClient as primaryDb };

export const db = useDirectHttp
  ? primaryDbClient
  : drizzle({
      client: createClient({
        url: `file:${env().NODE_ENV === "development" ? "./dev.db" : "///app/data/replica.db"}`,
        syncUrl: env().DATABASE_URL,
        authToken: env().DATABASE_AUTH_TOKEN,
        syncInterval: 60,
      }),
      schema,
    });
