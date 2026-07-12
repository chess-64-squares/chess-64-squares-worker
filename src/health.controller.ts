import { Controller, Get, Header, Inject, ServiceUnavailableException } from '@nestjs/common';
import { InjectDataSource } from '@nestjs/typeorm';
import Redis from 'ioredis';
import { DataSource } from 'typeorm';
import { QUEUES } from 'chess-64-squares-shared';
import { REDIS_CLIENT } from './infra/tokens';
import { QueueProducerService } from './infra/queue-producer.service';
import { WorkerMetricsService } from './infra/worker-metrics.service';
import { EnginePoolService } from './stockfish/engine-pool.service';

/** The worker's only HTTP surface: K8s probes + Prometheus scrape. */
@Controller()
export class WorkerHealthController {
  constructor(
    @Inject(REDIS_CLIENT) private readonly redis: Redis,
    @InjectDataSource() private readonly dataSource: DataSource,
    private readonly metricsService: WorkerMetricsService,
    private readonly producer: QueueProducerService,
    private readonly pool: EnginePoolService,
  ) {}

  @Get('healthz')
  healthz(): { status: string } {
    return { status: 'ok' };
  }

  @Get('readyz')
  async readyz(): Promise<Record<string, string>> {
    const [redisOk, pgOk] = await Promise.all([
      this.redis.ping().then(() => true).catch(() => false),
      this.dataSource.query('SELECT 1').then(() => true).catch(() => false),
    ]);
    if (!redisOk || !pgOk) {
      throw new ServiceUnavailableException({
        status: 'not-ready',
        redis: redisOk ? 'ok' : 'down',
        postgres: pgOk ? 'ok' : 'down',
      });
    }
    return {
      status: 'ready',
      redis: 'ok',
      postgres: 'ok',
      stockfish: this.pool.available ? 'ok' : 'unavailable',
    };
  }

  @Get('metrics')
  @Header('Content-Type', 'text/plain; version=0.0.4; charset=utf-8')
  async metrics(): Promise<string> {
    // refresh queue-depth gauges on scrape
    this.metricsService.stockfishBusy.set(this.pool.busyCount);
    await Promise.all(
      this.producer.queues().map(async ({ name, queue }) => {
        const counts = await queue
          .getJobCounts('waiting', 'active', 'delayed')
          .catch(() => ({ waiting: 0, active: 0, delayed: 0 }));
        this.metricsService.queueDepth.set(
          { queue: name },
          (counts.waiting ?? 0) + (counts.active ?? 0),
        );
      }),
    );
    void QUEUES; // (names come from the shared contract)
    return this.metricsService.metrics();
  }
}
