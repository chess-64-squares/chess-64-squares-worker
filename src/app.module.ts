import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { TypeOrmModule } from '@nestjs/typeorm';
import { LoggerModule } from 'nestjs-pino';
import { ALL_ENTITIES } from 'chess-64-squares-shared/db';
import configuration, { WorkerConfig } from './config/configuration';
import { WorkerHealthController } from './health.controller';
import { InfraModule } from './infra/infra.module';
import { AnalysisProcessor } from './processors/analysis.processor';
import { BotMoveProcessor } from './processors/bot-move.processor';
import { GameTimersProcessor } from './processors/game-timers.processor';
import { PersistenceProcessor } from './processors/persistence.processor';
import { EnginePoolService } from './stockfish/engine-pool.service';

/**
 * chess-64-squares-worker: consumes BullMQ queues, runs the Stockfish pool.
 * No WebSocket gateways, no business HTTP — it scales on CPU / queue depth,
 * completely independently of the gateway tier (ARCHITECTURE.md §2.4, §9).
 */
@Module({
  imports: [
    ConfigModule.forRoot({
      isGlobal: true,
      load: [configuration],
      // repo-root .env works whether the app runs from its own dir or the root
      envFilePath: ['.env', '../.env'],
    }),
    LoggerModule.forRoot({
      pinoHttp: {
        level: process.env.NODE_ENV === 'production' ? 'info' : 'debug',
        transport:
          process.env.NODE_ENV === 'production'
            ? undefined
            : { target: 'pino-pretty', options: { singleLine: true } },
        autoLogging: false,
        quietReqLogger: true,
      },
    }),
    TypeOrmModule.forRootAsync({
      inject: [ConfigService],
      useFactory: (config: ConfigService<WorkerConfig, true>) => {
        const pg = config.get('postgres', { infer: true });
        return {
          type: 'postgres' as const,
          host: pg.host,
          port: pg.port,
          username: pg.user,
          password: pg.password,
          database: pg.db,
          entities: ALL_ENTITIES,
          synchronize: false,
          extra: { max: 10 },
        };
      },
    }),
    InfraModule,
  ],
  controllers: [WorkerHealthController],
  providers: [
    EnginePoolService,
    GameTimersProcessor,
    PersistenceProcessor,
    BotMoveProcessor,
    AnalysisProcessor,
  ],
})
export class AppModule {}
