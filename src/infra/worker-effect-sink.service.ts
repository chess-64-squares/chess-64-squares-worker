import { Inject, Injectable } from '@nestjs/common';
import { Emitter } from '@socket.io/redis-emitter';
import type {
  EffectSink,
  EnqueueCommand,
  GameEvent,
  PersistCommand,
  TimerCommand,
} from 'chess-64-squares-shared';
import { SOCKET_EMITTER } from './tokens';
import { QueueProducerService } from './queue-producer.service';

/**
 * Worker counterpart of the backend's effect sink: events go out through the
 * Socket.IO Redis EMITTER (adapter protocol — exactly-once delivery to rooms
 * across all gateway instances), jobs go back into BullMQ.
 */
@Injectable()
export class WorkerEffectSink implements EffectSink {
  constructor(
    @Inject(SOCKET_EMITTER) private readonly emitter: Emitter,
    private readonly producer: QueueProducerService,
  ) {}

  emit(event: GameEvent): void {
    this.emitter.of(event.namespace).to(event.room).emit(event.event, event.payload);
  }

  schedule(timer: TimerCommand): Promise<void> {
    return this.producer.schedule(timer);
  }

  enqueue(cmd: EnqueueCommand): Promise<void> {
    return this.producer.enqueue(cmd);
  }

  persist(cmd: PersistCommand): Promise<void> {
    return this.producer.persist(cmd);
  }
}
