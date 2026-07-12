import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { WorkerConfig } from '../config/configuration';
import { UciEngine } from './uci-engine';

/**
 * Fixed pool of single-threaded Stockfish processes (size = vCPUs of the
 * pod). Stockfish is the CPU budget of this tier: the worker deployment
 * scales horizontally on queue depth, never by oversubscribing a pod
 * (ARCHITECTURE.md §9).
 *
 * If the binary is missing (dev machine without Stockfish), the pool reports
 * unavailable: bot moves fall back to the heuristic engine, analysis jobs
 * fail with an actionable message instead of hanging.
 */
@Injectable()
export class EnginePoolService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(EnginePoolService.name);
  private engines: UciEngine[] = [];
  private idle: UciEngine[] = [];
  private waiters: Array<(engine: UciEngine) => void> = [];
  available = false;

  constructor(private readonly config: ConfigService<WorkerConfig, true>) {}

  get busyCount(): number {
    return this.engines.length - this.idle.length;
  }

  async onModuleInit(): Promise<void> {
    const { path, poolSize } = this.config.get('stockfish', { infer: true });
    try {
      const first = await UciEngine.create(path);
      this.engines.push(first);
      this.idle.push(first);
      for (let i = 1; i < poolSize; i += 1) {
        const engine = await UciEngine.create(path);
        this.engines.push(engine);
        this.idle.push(engine);
      }
      this.available = true;
      this.logger.log(`Stockfish pool ready: ${poolSize} × "${path}" (Threads=1 each)`);
    } catch (err) {
      this.available = false;
      this.logger.warn(
        `Stockfish unavailable (${(err as Error).message}). ` +
          'Bot levels 3+ fall back to the heuristic engine; analysis jobs will fail. ' +
          'Install Stockfish and set STOCKFISH_PATH to enable.',
      );
    }
  }

  onModuleDestroy(): void {
    for (const engine of this.engines) engine.quit();
  }

  private acquire(): Promise<UciEngine> {
    const engine = this.idle.pop();
    if (engine) return Promise.resolve(engine);
    return new Promise((resolve) => this.waiters.push(resolve));
  }

  private release(engine: UciEngine): void {
    if (!engine.alive) {
      // replace a crashed engine best-effort
      this.engines = this.engines.filter((e) => e !== engine);
      const { path } = this.config.get('stockfish', { infer: true });
      void UciEngine.create(path)
        .then((fresh) => {
          this.engines.push(fresh);
          const waiter = this.waiters.shift();
          if (waiter) waiter(fresh);
          else this.idle.push(fresh);
        })
        .catch(() => {
          this.available = this.engines.length > 0;
        });
      return;
    }
    const waiter = this.waiters.shift();
    if (waiter) waiter(engine);
    else this.idle.push(engine);
  }

  async withEngine<T>(fn: (engine: UciEngine) => Promise<T>): Promise<T> {
    if (!this.available) {
      throw new Error(
        'Stockfish is not available on this worker (set STOCKFISH_PATH to a native binary)',
      );
    }
    const engine = await this.acquire();
    engine.busy = true;
    try {
      return await fn(engine);
    } finally {
      engine.busy = false;
      this.release(engine);
    }
  }
}
