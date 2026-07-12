import 'reflect-metadata';
import { ConfigService } from '@nestjs/config';
import { NestFactory } from '@nestjs/core';
import { Logger } from 'nestjs-pino';
import { AppModule } from './app.module';
import type { WorkerConfig } from './config/configuration';

async function bootstrap(): Promise<void> {
  const app = await NestFactory.create(AppModule, { bufferLogs: true });
  app.useLogger(app.get(Logger));
  app.enableShutdownHooks();

  const config = app.get(ConfigService<WorkerConfig, true>);
  const port = config.get('port', { infer: true });
  await app.listen(port); // health + metrics only
  app.get(Logger).log(`chess-64-squares-worker up — health/metrics on :${port}`);
}

void bootstrap();
