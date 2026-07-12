export interface WorkerConfig {
  nodeEnv: string;
  port: number;
  postgres: {
    host: string;
    port: number;
    user: string;
    password: string;
    db: string;
  };
  redis: { host: string; port: number; password?: string };
  stockfish: {
    path: string;
    poolSize: number;
    analysisDepth: number;
  };
  concurrency: {
    analysis: number;
    bot: number;
    persistence: number;
    timers: number;
  };
}

function int(value: string | undefined, fallback: number): number {
  const n = parseInt(value ?? '', 10);
  return Number.isFinite(n) ? n : fallback;
}

export default function configuration(): WorkerConfig {
  return {
    nodeEnv: process.env.NODE_ENV ?? 'development',
    port: int(process.env.WORKER_PORT, 3001),
    postgres: {
      host: process.env.POSTGRES_HOST ?? 'localhost',
      port: int(process.env.POSTGRES_PORT, 5432),
      user: process.env.POSTGRES_USER ?? 'chess64',
      password: process.env.POSTGRES_PASSWORD ?? 'chess64_dev_password',
      db: process.env.POSTGRES_DB ?? 'chess64',
    },
    redis: {
      host: process.env.REDIS_HOST ?? 'localhost',
      port: int(process.env.REDIS_PORT, 6379),
      password: process.env.REDIS_PASSWORD || undefined,
    },
    stockfish: {
      path: process.env.STOCKFISH_PATH ?? 'stockfish',
      poolSize: int(process.env.STOCKFISH_POOL_SIZE, 2),
      analysisDepth: int(process.env.ANALYSIS_DEPTH, 14),
    },
    concurrency: {
      analysis: int(process.env.WORKER_ANALYSIS_CONCURRENCY, 2),
      bot: int(process.env.WORKER_BOT_CONCURRENCY, 4),
      persistence: int(process.env.WORKER_PERSISTENCE_CONCURRENCY, 8),
      timers: int(process.env.WORKER_TIMER_CONCURRENCY, 16),
    },
  };
}
