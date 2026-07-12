import { Processor, WorkerHost } from '@nestjs/bullmq';
import { Inject, Logger } from '@nestjs/common';
import { InjectDataSource } from '@nestjs/typeorm';
import { Job } from 'bullmq';
import Redis from 'ioredis';
import { DataSource } from 'typeorm';
import {
  GameStateRecord,
  GameStateStore,
  PersistenceJob,
  QUEUES,
  RATING_DEFAULT,
  updateElo,
} from 'chess-64-squares-shared';
import {
  GameEntity,
  GameMoveEntity,
  RatingEntity,
  RatingHistoryEntity,
  UserEntity,
} from 'chess-64-squares-shared/db';
import { REDIS_CLIENT } from '../infra/tokens';
import { QueueProducerService } from '../infra/queue-producer.service';
import { WorkerMetricsService } from '../infra/worker-metrics.service';

const leaderboardKey = (category: string): string => `c64:lb:${category}`;
const profileKey = (userId: string): string => `c64:profile:${userId}`;

/**
 * Write-behind persistence (ARCHITECTURE.md §2.5): the hot path only touched
 * Redis; this consumer makes it durable. Move jobs are idempotent via the
 * (game_id, ply_number) PK; the finish job is the single transactional
 * "commit" of a game: result, moves backfill, Elo, history, leaderboard.
 */
@Processor(QUEUES.PERSISTENCE, {
  concurrency: parseInt(process.env.WORKER_PERSISTENCE_CONCURRENCY ?? '8', 10),
})
export class PersistenceProcessor extends WorkerHost {
  private readonly logger = new Logger(PersistenceProcessor.name);

  constructor(
    @InjectDataSource() private readonly dataSource: DataSource,
    @Inject(REDIS_CLIENT) private readonly redis: Redis,
    private readonly store: GameStateStore,
    private readonly producer: QueueProducerService,
    private readonly metrics: WorkerMetricsService,
  ) {
    super();
  }

  async process(job: Job<PersistenceJob>): Promise<void> {
    const end = this.metrics.jobDuration.startTimer({ queue: QUEUES.PERSISTENCE });
    try {
      const data = job.data;
      if (data.kind === 'move') {
        await this.persistMove(data);
      } else {
        await this.persistFinish(data.gameId);
      }
      this.metrics.jobsProcessed.inc({ queue: QUEUES.PERSISTENCE, outcome: 'ok' });
    } catch (err) {
      this.metrics.jobsProcessed.inc({ queue: QUEUES.PERSISTENCE, outcome: 'error' });
      throw err;
    } finally {
      end();
    }
  }

  private async persistMove(m: Extract<PersistenceJob, { kind: 'move' }>): Promise<void> {
    // idempotent: retried/duplicate jobs hit ON CONFLICT DO NOTHING.
    // At the 1M-CCU end this switches to multi-row batches / COPY — the queue
    // shape (one durable record per ply) stays identical.
    await this.dataSource
      .createQueryBuilder()
      .insert()
      .into(GameMoveEntity)
      .values({
        gameId: m.gameId,
        plyNumber: m.ply,
        san: m.san,
        uci: m.uci,
        fenAfter: m.fenAfter,
        clockWhiteMs: m.whiteMs,
        clockBlackMs: m.blackMs,
        playedAt: new Date(m.playedAt),
      })
      .orIgnore()
      .execute();
  }

  private async persistFinish(gameId: string): Promise<void> {
    const state = await this.store.load(gameId);
    if (!state) {
      this.logger.warn(`finish job for ${gameId}: live state missing (already persisted?)`);
      return;
    }
    if (state.phase === 'active') {
      throw new Error(`finish job for ${gameId} but the game is still active`);
    }

    await this.dataSource.transaction(async (manager) => {
      // backfill any moves whose async jobs are still in flight
      if (state.moves.length > 0) {
        await manager
          .createQueryBuilder()
          .insert()
          .into(GameMoveEntity)
          .values(
            state.moves.map((mv) => ({
              gameId,
              plyNumber: mv.ply,
              san: mv.san,
              uci: mv.uci,
              fenAfter: mv.fenAfter,
              clockWhiteMs: mv.whiteMs,
              clockBlackMs: mv.blackMs,
              playedAt: new Date(mv.at),
            })),
          )
          .orIgnore()
          .execute();
      }

      let ratingDelta = state.ratingDelta;
      if (state.rated && state.result && state.white.userId && state.black.userId) {
        ratingDelta = await this.applyRatings(manager, state);
      }

      await manager.update(GameEntity, gameId, {
        result: state.result,
        terminationReason: state.terminationReason,
        finalFen: state.fen,
        plyCount: state.ply,
        endedAt: new Date(state.endedAt ?? Date.now()),
        ratingDeltaWhite: ratingDelta?.white ?? null,
        ratingDeltaBlack: ratingDelta?.black ?? null,
      });

      // bot streak flair
      if (state.botColor && state.result) {
        const humanColor = state.botColor === 'w' ? 'b' : 'w';
        const humanId = humanColor === 'w' ? state.white.userId : state.black.userId;
        const humanWon =
          (humanColor === 'w' && state.result === '1-0') ||
          (humanColor === 'b' && state.result === '0-1');
        if (humanId) {
          if (humanWon) {
            await manager.increment(UserEntity, { id: humanId }, 'botStreak', 1);
          } else {
            await manager.update(UserEntity, humanId, { botStreak: 0 });
          }
        }
      }
    });

    // cache invalidation outside the txn
    const userIds = [state.white.userId, state.black.userId].filter(
      (v): v is string => v !== null,
    );
    if (userIds.length > 0) {
      await this.redis.del(...userIds.map(profileKey)).catch(() => undefined);
    }

    // auto-enqueue post-game analysis (§9) for real games
    if (state.result && state.ply >= 4) {
      await this.dataSource
        .createQueryBuilder()
        .insert()
        .into('game_analysis')
        .values({ game_id: gameId, status: 'queued', requested_at: new Date() })
        .orIgnore()
        .execute();
      await this.producer.enqueueAnalysis({ gameId, notifyUserIds: userIds });
    }

    this.logger.log(
      `persisted game ${gameId}: ${state.result ?? 'aborted'} (${state.terminationReason})`,
    );
  }

  /**
   * Authoritative Elo update: rows locked FOR UPDATE inside the transaction,
   * recomputed from current DB ratings (the in-game estimate shown at
   * game:end used the game-start snapshot).
   */
  private async applyRatings(
    manager: DataSource['manager'],
    state: GameStateRecord,
  ): Promise<{ white: number; black: number }> {
    const category = state.timeControl!.category;
    const whiteId = state.white.userId!;
    const blackId = state.black.userId!;

    const loadForUpdate = async (userId: string): Promise<RatingEntity> => {
      let row = await manager
        .getRepository(RatingEntity)
        .createQueryBuilder('r')
        .setLock('pessimistic_write')
        .where('r.user_id = :userId AND r.category = :category', { userId, category })
        .getOne();
      if (!row) {
        await manager
          .createQueryBuilder()
          .insert()
          .into(RatingEntity)
          .values({ userId, category, rating: RATING_DEFAULT, gamesPlayed: 0 })
          .orIgnore()
          .execute();
        row = await manager
          .getRepository(RatingEntity)
          .createQueryBuilder('r')
          .setLock('pessimistic_write')
          .where('r.user_id = :userId AND r.category = :category', { userId, category })
          .getOneOrFail();
      }
      return row;
    };

    // deterministic lock order prevents deadlocks between concurrent finishes
    const [first, second] = [whiteId, blackId].sort();
    const firstRow = await loadForUpdate(first!);
    const secondRow = await loadForUpdate(second!);
    const whiteRow = firstRow.userId === whiteId ? firstRow : secondRow;
    const blackRow = firstRow.userId === whiteId ? secondRow : firstRow;

    const scoreWhite = state.result === '1-0' ? 1 : state.result === '0-1' ? 0 : 0.5;
    const elo = updateElo(
      { rating: whiteRow.rating, gamesPlayed: whiteRow.gamesPlayed },
      { rating: blackRow.rating, gamesPlayed: blackRow.gamesPlayed },
      scoreWhite,
    );

    await manager.update(
      RatingEntity,
      { userId: whiteId, category },
      { rating: elo.ratingA, gamesPlayed: whiteRow.gamesPlayed + 1 },
    );
    await manager.update(
      RatingEntity,
      { userId: blackId, category },
      { rating: elo.ratingB, gamesPlayed: blackRow.gamesPlayed + 1 },
    );
    await manager.insert(RatingHistoryEntity, [
      { userId: whiteId, category, rating: elo.ratingA, gameId: state.gameId },
      { userId: blackId, category, rating: elo.ratingB, gameId: state.gameId },
    ]);

    // leaderboard ZSET follows the write (§2.7)
    await this.redis
      .zadd(leaderboardKey(category), elo.ratingA, whiteId, elo.ratingB, blackId)
      .catch(() => undefined);

    return { white: elo.deltaA, black: elo.deltaB };
  }
}
