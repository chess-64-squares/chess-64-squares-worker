import { Processor, WorkerHost } from '@nestjs/bullmq';
import { Inject, Logger } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { InjectDataSource } from '@nestjs/typeorm';
import { Emitter } from '@socket.io/redis-emitter';
import { Job } from 'bullmq';
import Redis from 'ioredis';
import { DataSource } from 'typeorm';
import {
  AnalysisJob,
  ChessGameEngine,
  Color,
  EngineEval,
  GameStateStore,
  QUEUES,
  STARTING_FEN,
  classifyMove,
  evalToWinPct,
  gameAccuracy,
  moveAccuracy,
  parseUci,
} from 'chess-64-squares-shared';
import {
  GameAnalysisEntity,
  GameEntity,
  GameMoveEntity,
  MoveAnalysisEntity,
} from 'chess-64-squares-shared/db';
import type { WorkerConfig } from '../config/configuration';
import { REDIS_CLIENT, SOCKET_EMITTER } from '../infra/tokens';
import { WorkerMetricsService } from '../infra/worker-metrics.service';
import { EnginePoolService } from '../stockfish/engine-pool.service';

const ANALYSIS_AVG_MS_KEY = 'c64:analysis:avgms';
const PLAY_NAMESPACE = '/play';

interface PlyRecord {
  ply: number;
  san: string;
  uci: string;
  fenAfter: string;
}

interface PositionEval {
  /** white-perspective evaluation */
  white: EngineEval;
  bestUci: string | null;
}

/**
 * Post-game Stockfish analysis (ARCHITECTURE.md §9): evaluates every position
 * once, classifies each move by win-probability drop, computes per-player
 * accuracy, stores everything in Postgres (computed once, reused forever) and
 * streams progress to the players over WS via the Redis emitter.
 */
@Processor(QUEUES.ANALYSIS, {
  concurrency: parseInt(process.env.WORKER_ANALYSIS_CONCURRENCY ?? '2', 10),
})
export class AnalysisProcessor extends WorkerHost {
  private readonly logger = new Logger(AnalysisProcessor.name);

  constructor(
    @InjectDataSource() private readonly dataSource: DataSource,
    @Inject(REDIS_CLIENT) private readonly redis: Redis,
    @Inject(SOCKET_EMITTER) private readonly emitter: Emitter,
    private readonly store: GameStateStore,
    private readonly pool: EnginePoolService,
    private readonly config: ConfigService<WorkerConfig, true>,
    private readonly metrics: WorkerMetricsService,
  ) {
    super();
  }

  async process(job: Job<AnalysisJob>): Promise<void> {
    const { gameId, notifyUserIds } = job.data;
    const startedAt = Date.now();
    const end = this.metrics.jobDuration.startTimer({ queue: QUEUES.ANALYSIS });

    try {
      const depth = job.data.depth ?? this.config.get('stockfish', { infer: true }).analysisDepth;
      const plies = await this.loadMoves(gameId);
      if (plies.length === 0) throw new Error('No moves to analyze');

      await this.dataSource.getRepository(GameAnalysisEntity).upsert(
        { gameId, status: 'running', depth },
        ['gameId'],
      );
      this.progress(gameId, notifyUserIds, 'running', 0, plies.length);

      // ── evaluate every position (0 = start, i = after ply i) ──
      const fens = [STARTING_FEN, ...plies.map((p) => p.fenAfter)];
      const evals: PositionEval[] = [];
      for (let i = 0; i < fens.length; i += 1) {
        evals.push(await this.evaluatePosition(fens[i]!, depth));
        if (i % 2 === 0 || i === fens.length - 1) {
          this.progress(gameId, notifyUserIds, 'running', Math.min(i, plies.length), plies.length);
        }
      }

      // ── classify each played move ──
      const rows: Array<Partial<MoveAnalysisEntity>> = [];
      const accuracies: Record<Color, number[]> = { w: [], b: [] };

      for (let k = 0; k < plies.length; k += 1) {
        const mover: Color = k % 2 === 0 ? 'w' : 'b';
        const before = evals[k]!;
        const after = evals[k + 1]!;

        const winWhiteBefore = evalToWinPct(before.white);
        const winWhiteAfter = evalToWinPct(after.white);
        const winBefore = mover === 'w' ? winWhiteBefore : 100 - winWhiteBefore;
        const winAfter = mover === 'w' ? winWhiteAfter : 100 - winWhiteAfter;

        const moverSign = mover === 'w' ? 1 : -1;
        const hadMate =
          before.white.mate !== undefined && Math.sign(before.white.mate) === moverSign;
        const hasMateNow =
          after.white.mate !== undefined && Math.sign(after.white.mate) === moverSign;
        const allowedMate =
          after.white.mate !== undefined && Math.sign(after.white.mate) === -moverSign;

        const classification = classifyMove({
          winPctBefore: winBefore,
          winPctAfter: winAfter,
          playedIsBest: before.bestUci !== null && plies[k]!.uci === before.bestUci,
          missedMate: hadMate && !hasMateNow,
          allowedMate,
        });
        accuracies[mover].push(moveAccuracy(winBefore, winAfter));

        rows.push({
          gameId,
          plyNumber: plies[k]!.ply,
          evalCp: after.white.mate !== undefined ? null : Math.round(after.white.cp ?? 0),
          evalMate: after.white.mate ?? null,
          bestMoveUci: before.bestUci,
          bestMoveSan: before.bestUci ? this.uciToSan(fens[k]!, before.bestUci) : null,
          classification,
          winPctWhite: Math.round(winWhiteAfter * 10) / 10,
        });
      }

      const accuracyWhite = gameAccuracy(accuracies.w);
      const accuracyBlack = gameAccuracy(accuracies.b);

      await this.dataSource.transaction(async (manager) => {
        await manager.delete(MoveAnalysisEntity, { gameId });
        await manager.insert(MoveAnalysisEntity, rows);
        await manager.upsert(
          GameAnalysisEntity,
          {
            gameId,
            status: 'complete',
            accuracyWhite,
            accuracyBlack,
            depth,
            completedAt: new Date(),
            error: null,
          },
          ['gameId'],
        );
      });

      // rolling average duration → queue ETAs shown to users (§2.9)
      const elapsed = Date.now() - startedAt;
      const prev = Number(await this.redis.get(ANALYSIS_AVG_MS_KEY).catch(() => null)) || elapsed;
      await this.redis
        .set(ANALYSIS_AVG_MS_KEY, String(Math.round(prev * 0.8 + elapsed * 0.2)))
        .catch(() => undefined);

      for (const userId of notifyUserIds) {
        this.emitter.of(PLAY_NAMESPACE).to(`user:${userId}`).emit('analysis:complete', {
          gameId,
          accuracyWhite,
          accuracyBlack,
        });
      }
      this.metrics.jobsProcessed.inc({ queue: QUEUES.ANALYSIS, outcome: 'ok' });
      this.logger.log(
        `analysis complete for ${gameId}: white ${accuracyWhite}% / black ${accuracyBlack}% (${elapsed} ms)`,
      );
    } catch (err) {
      const message = (err as Error).message;
      await this.dataSource
        .getRepository(GameAnalysisEntity)
        .upsert({ gameId, status: 'failed', error: message }, ['gameId'])
        .catch(() => undefined);
      this.progress(gameId, notifyUserIds, 'failed', 0, 0);
      this.metrics.jobsProcessed.inc({ queue: QUEUES.ANALYSIS, outcome: 'error' });
      throw err;
    } finally {
      end();
    }
  }

  /** game_moves is authoritative; fall back to live Redis state if the async persistence lags. */
  private async loadMoves(gameId: string): Promise<PlyRecord[]> {
    const game = await this.dataSource.getRepository(GameEntity).findOneBy({ id: gameId });
    if (!game) throw new Error('Game not found');
    const rows = await this.dataSource.getRepository(GameMoveEntity).find({
      where: { gameId },
      order: { plyNumber: 'ASC' },
    });
    if (rows.length >= game.plyCount && rows.length > 0) {
      return rows.map((r) => ({ ply: r.plyNumber, san: r.san, uci: r.uci, fenAfter: r.fenAfter }));
    }
    const state = await this.store.load(gameId);
    if (state && state.moves.length > 0) {
      return state.moves.map((m) => ({
        ply: m.ply,
        san: m.san,
        uci: m.uci,
        fenAfter: m.fenAfter,
      }));
    }
    return rows.map((r) => ({ ply: r.plyNumber, san: r.san, uci: r.uci, fenAfter: r.fenAfter }));
  }

  private async evaluatePosition(fen: string, depth: number): Promise<PositionEval> {
    // terminal positions need no engine
    const engine = new ChessGameEngine(fen);
    const status = engine.status();
    if (status.isOver) {
      if (status.reason === 'checkmate') {
        const mated = engine.turn;
        return { white: { mate: mated === 'w' ? -1 : 1 }, bestUci: null };
      }
      return { white: { cp: 0 }, bestUci: null };
    }

    const result = await this.pool.withEngine((e) => e.evaluate(fen, { depth, multiPv: 1 }));
    const line = result.lines[0];
    const stm = fen.split(' ')[1] as Color;
    const sign = stm === 'w' ? 1 : -1;
    const white: EngineEval =
      line?.mate !== undefined
        ? { mate: line.mate * sign }
        : { cp: (line?.cp ?? 0) * sign };
    return {
      white,
      bestUci: result.bestUci !== '(none)' ? result.bestUci : null,
    };
  }

  private uciToSan(fen: string, uci: string): string | null {
    try {
      return new ChessGameEngine(fen).applyMove(parseUci(uci)).san;
    } catch {
      return null;
    }
  }

  private progress(
    gameId: string,
    userIds: string[],
    status: 'running' | 'failed',
    completedPlies: number,
    totalPlies: number,
  ): void {
    for (const userId of userIds) {
      this.emitter.of(PLAY_NAMESPACE).to(`user:${userId}`).emit('analysis:progress', {
        gameId,
        status,
        completedPlies,
        totalPlies,
      });
    }
  }
}
