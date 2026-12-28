/**
 * The shared limiter, against a real Postgres.
 *
 * Skipped unless `VERITY_TEST_DATABASE_URL` is set — see the pgvector
 * integration test for the one-line Docker command. A mock would be worthless
 * here: the previous store failed by answering with a shape nobody expected,
 * and what matters is that the counting statement holds under concurrency.
 */
import { readFileSync } from "node:fs";

import { Client } from "pg";

import type { BucketConfig } from "@/lib/demo/rate-limit";
import { assertDisposableDatabase } from "@/test-support/disposable-database";

const DATABASE_URL = process.env.VERITY_TEST_DATABASE_URL;
if (DATABASE_URL) assertDisposableDatabase(DATABASE_URL);
const describeIfDatabase = DATABASE_URL ? describe : describe.skip;

const bucket = (over: Partial<BucketConfig> = {}): BucketConfig => ({
  name: "t",
  perVisitorLimit: 3,
  perVisitorWindowMs: 60 * 60 * 1000,
  globalDailyLimit: 100,
  ...over,
});

describeIfDatabase("shared rate limit", () => {
  let client: Client;
  let limiter: typeof import("../shared");
  let database: typeof import("../../db/client");
  const saved = { url: process.env.DATABASE_URL, env: process.env.VERCEL_ENV };

  beforeAll(async () => {
    client = new Client({ connectionString: DATABASE_URL });
    await client.connect();
    await client.query(`drop table if exists usage_counters`);
    // The shipped definition, not a copy of it.
    const schema = readFileSync("src/lib/db/schema.sql", "utf8");
    await client.query(schema.slice(schema.indexOf("create table if not exists usage_counters")));

    // Read at import, so set first. Production, because elsewhere the limits
    // are raised and the numbers under test would not be the real ones.
    process.env.DATABASE_URL = DATABASE_URL;
    process.env.VERCEL_ENV = "production";
    limiter = await import("../shared");
    database = await import("../../db/client");
  });

  afterAll(async () => {
    await database.db().end();
    await client.query(`drop table if exists usage_counters`);
    await client.end();
    if (saved.url === undefined) delete process.env.DATABASE_URL;
    else process.env.DATABASE_URL = saved.url;
    if (saved.env === undefined) delete process.env.VERCEL_ENV;
    else process.env.VERCEL_ENV = saved.env;
  });

  beforeEach(async () => {
    limiter.__resetSharedRateLimitState();
    await client.query(`delete from usage_counters`);
  });

  it("counts down and then refuses", async () => {
    const results = [];
    for (let i = 0; i < 4; i++) results.push(await limiter.checkRateLimit("1.1.1.1", bucket()));
    expect(results.map((r) => r.allowed)).toEqual([true, true, true, false]);
    expect(results.map((r) => r.remaining)).toEqual([2, 1, 0, 0]);
    expect(results.every((r) => r.distributed)).toBe(true);
    expect(results[3].retryAfterSeconds).toBeGreaterThan(0);
  });

  it("holds when requests arrive together", async () => {
    const results = await Promise.all(
      Array.from({ length: 20 }, () => limiter.checkRateLimit("1.1.1.1", bucket()))
    );
    expect(results.filter((r) => r.allowed)).toHaveLength(3);
  });

  it("enforces the daily ceiling across visitors", async () => {
    const tiny = bucket({ globalDailyLimit: 2 });
    expect((await limiter.checkRateLimit("a", tiny)).allowed).toBe(true);
    expect((await limiter.checkRateLimit("b", tiny)).allowed).toBe(true);
    expect((await limiter.checkRateLimit("c", tiny)).allowed).toBe(false);
  });

  it("does not let one refused visitor spend everyone else's day", async () => {
    const small = bucket({ perVisitorLimit: 1, globalDailyLimit: 5 });
    for (let i = 0; i < 10; i++) await limiter.checkRateLimit("greedy", small);
    expect((await limiter.checkRateLimit("patient", small)).allowed).toBe(true);
  });

  it("never stores the visitor's address", async () => {
    await limiter.checkRateLimit("203.0.113.9", bucket());
    const { rows } = await client.query(`select key from usage_counters`);
    expect(rows).toHaveLength(2);
    expect(JSON.stringify(rows)).not.toContain("203.0.113.9");
  });

  it("sweeps closed windows and keeps live ones", async () => {
    await client.query(
      `insert into usage_counters values ('old', 9, now() - interval '1 day'), ('live', 9, now() + interval '1 day')`
    );
    await limiter.checkRateLimit("a", bucket());
    const { rows } = await client.query(`select key from usage_counters where key in ('old', 'live')`);
    expect(rows.map((r) => r.key)).toEqual(["live"]);
  });

  it("falls back, and says so, when the table is missing", async () => {
    const quiet = jest.spyOn(console, "error").mockImplementation(() => {});
    await client.query(`alter table usage_counters rename to usage_counters_away`);
    try {
      expect(await limiter.isSharedLimitWorking()).toBe(false);
      const result = await limiter.checkRateLimit("fallback", bucket());
      expect(result).toMatchObject({ allowed: true, distributed: false });
    } finally {
      await client.query(`alter table usage_counters_away rename to usage_counters`);
      quiet.mockRestore();
    }
    expect(await limiter.isSharedLimitWorking()).toBe(true);
  });
});
