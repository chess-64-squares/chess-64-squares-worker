import { Global, Module } from '@nestjs/common';
import { BullModule } from '@nestjs/bullmq';
import { ConfigService } from '@nestjs/config';
import { Emitter } from '@socket.io/redis-emitter';
import Redis from 'ioredis';
import { GameStateStore, QUEUES } from 'chess-64-squares-shared';
import type { WorkerConfig } from '../config/configuration';
import { QueueProducerService } from './queue-producer.service';
import { REDIS_CLIENT, SOCKET_EMITTER } from './tokens';
import { WorkerEffectSink } from './worker-effect-sink.service';
import { WorkerMetricsService } from './worker-metrics.service';

export { REDIS_CLIENT, SOCKET_EMITTER } from './tokens';

/**
 * Worker infrastructure: Redis client, live-game-state store, the Socket.IO
 * Redis EMITTER (speaks the adapter protocol directly — worker-originated
 * events reach sockets on any gateway instance with no relay hop), and the
 * BullMQ queues this tier consumes AND produces into (a bot move enqueues
 * persistence + timers exactly like the gateway does).
 */
@Global()
@Module({
  imports: [
    BullModule.forRootAsync({
      inject: [ConfigService],
      useFactory: (config: ConfigService<WorkerConfig, true>) => {
        const redis = config.get('redis', { infer: true });
        return {
          connection: { host: redis.host, port: redis.port, password: redis.password },
          defaultJobOptions: {
            removeOnComplete: { count: 1000 },
            removeOnFail: { count: 5000 },
            attempts: 3,
            backoff: { type: 'exponential', delay: 1000 },
          },
        };
      },
    }),
    BullModule.registerQueue(
      { name: QUEUES.ANALYSIS },
      { name: QUEUES.BOT_MOVES },
      { name: QUEUES.PERSISTENCE },
      { name: QUEUES.GAME_TIMERS },
    ),
  ],
  providers: [
    {
      provide: REDIS_CLIENT,
      inject: [ConfigService],
      useFactory: (config: ConfigService<WorkerConfig, true>) => {
        const { host, port, password } = config.get('redis', { infer: true });
        const client = new Redis({
          host,
          port,
          password,
          maxRetriesPerRequest: 2,
          retryStrategy: (times) => Math.min(times * 200, 5_000),
        });
        client.on('error', () => undefined);
        return client;
      },
    },
    {
      provide: SOCKET_EMITTER,
      inject: [REDIS_CLIENT],
      useFactory: (redis: Redis) => new Emitter(redis),
    },
    {
      provide: GameStateStore,
      inject: [REDIS_CLIENT],
      useFactory: (redis: Redis) => new GameStateStore(redis),
    },
    QueueProducerService,
    WorkerEffectSink,
    WorkerMetricsService,
  ],
  exports: [
    BullModule,
    REDIS_CLIENT,
    SOCKET_EMITTER,
    GameStateStore,
    QueueProducerService,
    WorkerEffectSink,
    WorkerMetricsService,
  ],
})
export class InfraModule {}
