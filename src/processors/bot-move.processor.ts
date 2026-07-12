import { Processor, WorkerHost } from '@nestjs/bullmq';
import { Logger } from '@nestjs/common';
import { Job } from 'bullmq';
import {
  BotMoveJob,
  ChessGameEngine,
  GameActionError,
  GameStateStore,
  MoveInput,
  QUEUES,
  applyMoveAction,
  executeEffects,
  findBotLevel,
  parseUci,
  pickHeuristicBotMove,
} from 'chess-64-squares-shared';
import { EnginePoolService } from '../stockfish/engine-pool.service';
import { WorkerEffectSink } from '../infra/worker-effect-sink.service';
import { WorkerMetricsService } from '../infra/worker-metrics.service';

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

/**
 * Bot move computation — CPU-heavy path, never inline in a gateway handler
 * (ARCHITECTURE.md §2.4). The computed move is then applied through the SAME
 * pure game logic and validation path as a human move.
 */
@Processor(QUEUES.BOT_MOVES, {
  concurrency: parseInt(process.env.WORKER_BOT_CONCURRENCY ?? '4', 10),
})
export class BotMoveProcessor extends WorkerHost {
  private readonly logger = new Logger(BotMoveProcessor.name);

  constructor(
    private readonly store: GameStateStore,
    private readonly pool: EnginePoolService,
    private readonly sink: WorkerEffectSink,
    private readonly metrics: WorkerMetricsService,
  ) {
    super();
  }

  async process(job: Job<BotMoveJob>): Promise<void> {
    const end = this.metrics.jobDuration.startTimer({ queue: QUEUES.BOT_MOVES });
    try {
      const { gameId, botLevel, ply, expectedFen } = job.data;

      // cheap stale short-circuit before burning engine time
      const preState = await this.store.load(gameId);
      if (
        !preState ||
        preState.phase !== 'active' ||
        preState.ply !== ply ||
        preState.fen !== expectedFen
      ) {
        this.metrics.jobsProcessed.inc({ queue: QUEUES.BOT_MOVES, outcome: 'stale' });
        return;
      }

      const move = await this.computeMove(expectedFen, botLevel);

      const effects = await this.store.withLock(gameId, async (state) => {
        if (!state || state.phase !== 'active' || state.ply !== ply) {
          return { result: null };
        }
        const fx = applyMoveAction(state, { isBot: true }, move, Date.now());
        return { save: fx.state, result: fx };
      });

      if (effects) await executeEffects(effects, this.sink);
      this.metrics.jobsProcessed.inc({ queue: QUEUES.BOT_MOVES, outcome: 'ok' });
    } catch (err) {
      if (err instanceof GameActionError) {
        // game ended / position changed between compute and apply — fine
        this.metrics.jobsProcessed.inc({ queue: QUEUES.BOT_MOVES, outcome: 'stale' });
        return;
      }
      this.metrics.jobsProcessed.inc({ queue: QUEUES.BOT_MOVES, outcome: 'error' });
      throw err;
    } finally {
      end();
    }
  }

  /** Difficulty mapping lives in chess-64-squares-shared (BOT_LEVELS, §8). */
  private async computeMove(fen: string, botLevel: number): Promise<MoveInput> {
    const spec = findBotLevel(botLevel);
    if (!spec) throw new Error(`Unknown bot level ${botLevel}`);

    if (spec.engine === 'heuristic') {
      // µs of CPU — add a human-feeling delay so the reply isn't instant
      await sleep(400 + Math.random() * 900);
      return pickHeuristicBotMove(fen, botLevel as 1 | 2);
    }

    if (!this.pool.available) {
      this.logger.warn(
        `Stockfish unavailable — bot level ${botLevel} falling back to heuristic engine`,
      );
      await sleep(400 + Math.random() * 900);
      return pickHeuristicBotMove(fen, 2);
    }

    const cfg = spec.stockfish!;
    const result = await this.pool.withEngine((engine) =>
      engine.evaluate(fen, {
        depth: cfg.depth,
        movetimeMs: cfg.movetimeMs,
        multiPv: cfg.multiPv,
        skillLevel: cfg.skillLevel,
      }),
    );

    if (result.bestUci === '(none)' || result.lines.length === 0) {
      // terminal position raced in — let the stale check in apply handle it
      return pickHeuristicBotMove(fen, 2);
    }

    // weighted pick among MultiPV lines: believable inaccuracy, not a hard
    // depth cap that still finds every tactic
    const uci = this.pickLine(result.lines.map((l) => l.pvUci), cfg.pickSharpness);
    // guard: engine PV move must be legal in this exact position
    try {
      new ChessGameEngine(fen).applyMove(parseUci(uci));
      return parseUci(uci);
    } catch {
      return parseUci(result.bestUci);
    }
  }

  private pickLine(uciLines: string[], sharpness: number): string {
    if (uciLines.length === 1) return uciLines[0]!;
    const decay = Math.max(0.05, 1 - sharpness);
    const weights = uciLines.map((_, i) => decay ** i);
    const total = weights.reduce((s, w) => s + w, 0);
    let r = Math.random() * total;
    for (let i = 0; i < uciLines.length; i += 1) {
      r -= weights[i]!;
      if (r <= 0) return uciLines[i]!;
    }
    return uciLines[0]!;
  }
}
