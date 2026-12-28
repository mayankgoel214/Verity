import { createHash } from "node:crypto";

import * as Sentry from "@sentry/nextjs";

import { db, isDatabaseConfigured } from "../db/client";
import { type BucketConfig, checkRateLimit as checkInMemory, type RateLimitResult } from "../demo/rate-limit";

/**
 * Rate limiting that actually holds.
 *
 * The in-memory limiter is decorative in production. Its state lives in a
 * module-level Map, so it resets on every cold start and is per-instance
 * besides: a visitor who keeps requesting simply gets a fresh allowance from
 * whichever lambda answers.
 *
 * This is a fixed window counted in Postgres. It used to be Upstash Redis, and
 * by December 2026 that store was answering 200 with a body that was not a
 * pipeline result, so every call fell through to the in-memory limiter and
 * nothing said so. The database is already here, is already required for saved
 * reports, and is one fewer account whose quiet death weakens a cost control.
 *
 * Fixed rather than sliding because the failure mode of a fixed window — up to
 * double the limit across a boundary — costs a few cents here.
 *
 * When the database is unreachable the in-memory limiter takes over. That is a
 * deliberate fail-open: refusing every visitor because a store is down is worse
 * than a weakened ceiling. It is reported to Sentry, and /api/health?deep=1
 * checks for it, because the last time it happened nobody knew.
 */

let unavailableUntil = 0;

const DAY_MS = 24 * 60 * 60 * 1000;

/**
 * Which environment's allowance a request spends.
 *
 * Preview and production share a database, and without this they would
 * increment the same counters — so a preview deployment could exhaust
 * production's daily ceiling before anyone visited it. The namespace is derived
 * rather than configured, so a new preview gets its own allowance without
 * anyone remembering to set anything.
 */
const NAMESPACE =
  process.env.VERITY_RATE_LIMIT_NAMESPACE ??
  (process.env.VERCEL_ENV === "production"
    ? "prod"
    : process.env.VERCEL_ENV
      ? `preview-${process.env.VERCEL_GIT_COMMIT_REF ?? "unknown"}`
      : `local-${process.env.NODE_ENV ?? "dev"}`);

/**
 * Production's ceilings are a cost control. Everywhere else they exist only to
 * catch a runaway loop, and holding a test suite to three runs an hour means
 * the suite fails for reasons that have nothing to do with the code.
 */
const IS_PRODUCTION = process.env.VERCEL_ENV === "production";

function limitsFor(config: BucketConfig): BucketConfig {
  if (IS_PRODUCTION) return config;
  return {
    ...config,
    perVisitorLimit: Math.max(config.perVisitorLimit, 50),
    globalDailyLimit: Math.max(config.globalDailyLimit, 500),
  };
}

/**
 * The visitor is hashed because this table sits next to people's documents and
 * has no need to know their address, only to recognise it again within the hour.
 */
function visitorCounterKey(config: BucketConfig, visitorKey: string, now: number): string {
  const window = Math.floor(now / config.perVisitorWindowMs);
  const visitor = createHash("sha256").update(visitorKey).digest("base64url").slice(0, 22);
  return `${NAMESPACE}:${config.name}:${window}:${visitor}`;
}

function globalCounterKey(config: BucketConfig, now: number): string {
  return `${NAMESPACE}:${config.name}:global:${Math.floor(now / DAY_MS)}`;
}

export interface DistributedRateLimitResult extends RateLimitResult {
  /** False when this fell back to the per-instance limiter. */
  distributed: boolean;
}

export async function checkRateLimit(
  visitorKey: string,
  bucket: BucketConfig
): Promise<DistributedRateLimitResult> {
  const config = limitsFor(bucket);
  const now = Date.now();

  // After a failure, stop trying for a minute. Retrying a dead store on every
  // request turns one outage into latency on every response.
  if (!isDatabaseConfigured || now < unavailableUntil) {
    return { ...checkInMemory(visitorKey, config), distributed: false };
  }

  try {
    const sql = db();
    const visitorEndsAt = new Date(
      (Math.floor(now / config.perVisitorWindowMs) + 1) * config.perVisitorWindowMs
    );
    const dayEndsAt = new Date((Math.floor(now / DAY_MS) + 1) * DAY_MS);

    // One statement, so concurrent requests cannot both read "one left".
    // The daily counter moves only for a visitor who is within their own
    // allowance: counting refusals would let one person holding down a button
    // use up the day for everybody else.
    const [row] = await sql<{ visitor_count: number; global_count: number | null }[]>`
      with visitor as (
        insert into usage_counters as c (key, count, expires_at)
        values (${visitorCounterKey(config, visitorKey, now)}, 1, ${visitorEndsAt})
        on conflict (key) do update set count = c.count + 1
        returning count
      ), everyone as (
        insert into usage_counters as c (key, count, expires_at)
        select ${globalCounterKey(config, now)}, 1, ${dayEndsAt}::timestamptz
        from visitor where visitor.count <= ${config.perVisitorLimit}
        on conflict (key) do update set count = c.count + 1
        returning count
      )
      select (select count from visitor) as visitor_count,
             (select count from everyone) as global_count
    `;
    const visitorCount = row.visitor_count;
    const globalCount = row.global_count;

    // The first request of each day clears out counters whose window has
    // closed. Losing this is not a reason to distrust the count above.
    if (globalCount === 1) {
      await sql`delete from usage_counters where expires_at < now()`.catch((error) =>
        console.error("Could not sweep expired usage counters:", error)
      );
    }

    if (globalCount === null) {
      return {
        allowed: false,
        remaining: 0,
        retryAfterSeconds: Math.ceil((visitorEndsAt.getTime() - now) / 1000),
        reason: `You have had your ${config.perVisitorLimit} runs for this hour. The limit exists because each one costs real money against a real model; it resets within the hour, and the repository runs the whole thing locally with your own key.`,
        distributed: true,
      };
    }

    if (globalCount > config.globalDailyLimit) {
      return {
        allowed: false,
        remaining: 0,
        retryAfterSeconds: Math.ceil((dayEndsAt.getTime() - now) / 1000),
        reason:
          "Verity has hit its limit for today. Every run calls a real model on a real budget, so the ceiling is deliberate rather than a fault — try again tomorrow, or clone the repository and run it with your own key.",
        distributed: true,
      };
    }

    return {
      allowed: true,
      remaining: Math.max(0, config.perVisitorLimit - visitorCount),
      distributed: true,
    };
  } catch (error) {
    console.error("Shared rate limit unavailable, falling back to per-instance:", error);
    Sentry.captureException(error);
    unavailableUntil = now + 60_000;
    return { ...checkInMemory(visitorKey, config), distributed: false };
  }
}

/** Whether the shared counters can be read right now. */
export async function isSharedLimitWorking(): Promise<boolean> {
  if (!isDatabaseConfigured) return false;
  try {
    await db()`select 1 from usage_counters limit 1`;
    return true;
  } catch (error) {
    console.error("[health] shared rate limit is unavailable:", error);
    return false;
  }
}

/** Test seam. */
export function __resetSharedRateLimitState(): void {
  unavailableUntil = 0;
}
