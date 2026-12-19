import { serve } from "@hono/node-server";
import { createApp } from "./app.js";
import { loadConfig } from "./config.js";
import {
  InMemoryRepository,
  JsonFileRepository,
  PostgresRepository,
  type Repository,
} from "./db/repository.js";
import {
  AuthService,
  PostgresChallengeStore,
  PostgresRateLimitStore,
  SlidingWindowRateLimiter,
} from "./services/auth.js";
import { PostgresSponsorSpendStore, StellarFeeSponsorService } from "./services/relayer.js";
import { SorobanTransactionService } from "./services/soroban-tx.js";
import { LocalDiskObjectStorage, S3CompatibleObjectStorage } from "./services/storage.js";
import { TtlMaintenanceWorker } from "./services/ttl-worker.js";

const config = loadConfig();

function selectRepository(): Repository {
  if (process.env.USE_IN_MEMORY_DB === "true") {
    return new InMemoryRepository();
  }
  if (process.env.USE_POSTGRES_DB === "true") {
    const pgRepo = new PostgresRepository(config.databaseUrl);
    void pgRepo.ensureSchema().catch((err) => {
      console.error("Failed to initialize PostgreSQL schema:", err);
    });
    return pgRepo;
  }
  return new JsonFileRepository(".data/veritag-db.json");
}

const repo = selectRepository();
const storage =
  process.env.USE_S3_STORAGE === "true"
    ? new S3CompatibleObjectStorage({
        endpoint: config.s3Endpoint,
        bucket: config.s3Bucket,
        localFallbackDir: config.localStorageDir,
      })
    : new LocalDiskObjectStorage(config.localStorageDir, config.s3Bucket);

let auth: AuthService | undefined;
let rateLimiter: SlidingWindowRateLimiter | undefined;
let relayer: StellarFeeSponsorService | undefined;
let pruneTimer: NodeJS.Timeout | undefined;

if (repo instanceof PostgresRepository) {
  const pool = repo.getPool();
  const challengeStore = new PostgresChallengeStore(pool);
  const rateLimitStore = new PostgresRateLimitStore(pool);
  const sponsorSpendStore = new PostgresSponsorSpendStore(pool);

  auth = new AuthService(config.jwtSecret, {
    appBaseUrl: config.appBaseUrl,
    allowRawP256Fallback: config.allowRawP256Fallback,
    challengeStore,
  });
  rateLimiter = new SlidingWindowRateLimiter(config.rateLimitPerMin, 60_000, rateLimitStore);
  relayer = new StellarFeeSponsorService({
    sponsorSecret: config.sponsorSecret,
    networkPassphrase: config.networkPassphrase,
    quota: {
      maxStroopsPerUserWindow: config.maxSponsorStroopsPerUserWindow,
    },
    spendStore: sponsorSpendStore,
  });

  const PRUNE_INTERVAL_MS = 5 * 60_000;
  pruneTimer = setInterval(() => {
    const nowMs = Date.now();
    void Promise.all([
      challengeStore.pruneExpired(Math.floor(nowMs / 1000)),
      rateLimitStore.pruneExpired(nowMs - 60_000),
      sponsorSpendStore.pruneExpired(nowMs - 3_600_000),
    ]).catch((err) => {
      console.error("Failed to prune expired store rows:", err);
    });
  }, PRUNE_INTERVAL_MS);
  pruneTimer.unref();
}

const sorobanTx = new SorobanTransactionService(config);
const ttlWorker = new TtlMaintenanceWorker({ config, repo, sorobanTx });
ttlWorker.start();

const app = createApp({ config, repo, auth, rateLimiter, relayer, storage, sorobanTx, ttlWorker });

const server = serve(
  {
    fetch: app.fetch,
    port: config.port,
  },
  (info) => {
    console.log(
      `Veritag backend listening on http://localhost:${info.port} (${config.stellarNetwork})`,
    );
  },
);

function handleShutdown(signal: NodeJS.Signals): void {
  console.log(`Received ${signal}, shutting down Veritag backend gracefully...`);
  if (pruneTimer) {
    clearInterval(pruneTimer);
  }
  ttlWorker.stop();
  server.close(() => {
    process.exit(0);
  });
}

process.on("SIGTERM", () => handleShutdown("SIGTERM"));
process.on("SIGINT", () => handleShutdown("SIGINT"));
