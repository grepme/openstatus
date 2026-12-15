import { createClient } from "@libsql/client";
import { drizzle } from "drizzle-orm/libsql";
import { drizzle as drizzleHttp } from "drizzle-orm/libsql/http";

import { env } from "../env.mjs";
import * as schema from "./schema";

const useDirectHttp =
  Boolean(process.env.CPCAT_URL || process.env.CPCAT_ANALYTICS_URL) ||
  process.env.LIBSQL_DISABLE_REPLICA === "true";

export const syncDB = useDirectHttp
  ? drizzleHttp({
      connection: {
        url: env.DATABASE_URL,
        authToken: env.DATABASE_AUTH_TOKEN,
      },
      schema,
    })
  : drizzle({
      client: createClient({
        url: "file:///app/data/replica.db",
        syncUrl: env.DATABASE_URL,
        authToken: env.DATABASE_AUTH_TOKEN,
        syncInterval: 60,
      }),
      schema,
    });
