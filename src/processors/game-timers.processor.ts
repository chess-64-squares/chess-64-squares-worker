import { Processor, WorkerHost } from '@nestjs/bullmq';
import { Logger } from '@nestjs/common';
import { Job } from 'bullmq';
import {
  GameStateStore,
  GameTimerJob,
  QUEUES,
  checkFlagAction,
  executeEffects,
  forfeitDisconnectedAction,
} from 'chess-64-squares-shared';
import { WorkerEffectSink } from '../infra/worker-effect-sink.service';
import { WorkerMetricsService } from '../infra/worker-metrics.service';

/**
 * Delayed adjudication jobs: flag falls and disconnect forfeits. These make
 * the clock server-authoritative even when BOTH players walk away — no
 * gateway instance needs to be watching a game for it to end correctly.
 * Stale jobs (the ply advanced / player reconnected) no-op by design.
 */
@Processor(QUEUES.GAME_TIMERS, {
  concurrency: parseInt(process.env.WORKER_TIMER_CONCURRENCY ?? '16', 10),
})
export class GameTimersProcessor extends WorkerHost {
  private readonly logger = new Logger(GameTimersProcessor.name);

  constructor(
    private readonly store: GameStateStore,
    private readonly sink: WorkerEffectSink,
    private readonly metrics: WorkerMetricsService,
  ) {
    super();
  }

  async process(job: Job<GameTimerJob>): Promise<void> {
    const end = this.metrics.jobDuration.startTimer({ queue: QUEUES.GAME_TIMERS });
    try {
      const data = job.data;
      const now = Date.now();

      const effects = await this.store.withLock(data.gameId, async (state) => {
        if (!state) return { result: null };
        const fx =
          data.kind === 'flag-check'
            ? checkFlagAction(state, data.ply, now)
            : forfeitDisconnectedAction(
                state,
                data.userId,
                // grace already elapsed by construction; pass a floor value
                1,
                now,
              );
        if (!fx) return { result: null };
        return { save: fx.state, result: fx };
      });

      if (effects) {
        await executeEffects(effects, this.sink);
        this.logger.log(
          `adjudicated ${data.kind} for game ${data.gameId}: ${effects.state.terminationReason}`,
        );
      }
      this.metrics.jobsProcessed.inc({ queue: QUEUES.GAME_TIMERS, outcome: 'ok' });
    } catch (err) {
      this.metrics.jobsProcessed.inc({ queue: QUEUES.GAME_TIMERS, outcome: 'error' });
      throw err;
    } finally {
      end();
    }
  }
}
