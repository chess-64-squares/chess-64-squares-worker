import { Injectable } from '@nestjs/common';
import {
  Counter,
  Gauge,
  Histogram,
  Registry,
  collectDefaultMetrics,
} from 'prom-client';

/** Worker-tier Prometheus metrics (ARCHITECTURE.md §2.10). */
@Injectable()
export class WorkerMetricsService {
  readonly registry = new Registry();

  readonly jobDuration = new Histogram({
    name: 'c64_worker_job_duration_seconds',
    help: 'Job processing duration',
    labelNames: ['queue'] as const,
    buckets: [0.05, 0.2, 0.5, 1, 2, 5, 15, 30, 60, 120],
    registers: [this.registry],
  });

  readonly jobsProcessed = new Counter({
    name: 'c64_worker_jobs_total',
    help: 'Jobs processed',
    labelNames: ['queue', 'outcome'] as const,
    registers: [this.registry],
  });

  readonly stockfishBusy = new Gauge({
    name: 'c64_stockfish_pool_busy',
    help: 'Stockfish engines currently searching',
    registers: [this.registry],
  });

  readonly queueDepth = new Gauge({
    name: 'c64_bull_queue_depth',
    help: 'Waiting + active jobs per queue',
    labelNames: ['queue'] as const,
    registers: [this.registry],
  });

  constructor() {
    collectDefaultMetrics({ register: this.registry });
  }

  metrics(): Promise<string> {
    return this.registry.metrics();
  }
}
