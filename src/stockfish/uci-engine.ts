import { spawn, type ChildProcessWithoutNullStreams } from 'child_process';

export interface EngineLineScore {
  multipv: number;
  /** centipawns from the SIDE TO MOVE's perspective (UCI convention) */
  cp?: number;
  /** mate in N from the side to move's perspective */
  mate?: number;
  /** first move of the principal variation, UCI */
  pvUci: string;
  depth: number;
}

export interface EvaluateOptions {
  depth?: number;
  movetimeMs?: number;
  multiPv?: number;
  /** Stockfish "Skill Level" 0–20 */
  skillLevel?: number;
}

export interface EvaluateResult {
  /** "(none)" when the position is terminal */
  bestUci: string;
  lines: EngineLineScore[];
}

const INIT_TIMEOUT_MS = 15_000;
const GO_TIMEOUT_MS = 60_000;

/**
 * One native Stockfish process driven over UCI (stdin/stdout). Engines are
 * pinned single-threaded (Threads=1) — parallelism comes from the POOL, one
 * engine per vCPU, which makes worker CPU sizing linear and predictable.
 */
export class UciEngine {
  private proc: ChildProcessWithoutNullStreams;
  private buffer = '';
  private lineHandler: ((line: string) => void) | null = null;
  private dead = false;
  busy = false;

  private constructor(binaryPath: string) {
    this.proc = spawn(binaryPath, [], { stdio: ['pipe', 'pipe', 'pipe'] });
    this.proc.stdout.setEncoding('utf8');
    this.proc.stdout.on('data', (chunk: string) => {
      this.buffer += chunk;
      let idx: number;
      while ((idx = this.buffer.indexOf('\n')) >= 0) {
        const line = this.buffer.slice(0, idx).trim();
        this.buffer = this.buffer.slice(idx + 1);
        if (line && this.lineHandler) this.lineHandler(line);
      }
    });
    this.proc.on('exit', () => {
      this.dead = true;
    });
  }

  get alive(): boolean {
    return !this.dead;
  }

  static async create(binaryPath: string): Promise<UciEngine> {
    const engine = new UciEngine(binaryPath);
    await new Promise<void>((resolve, reject) => {
      const timeout = setTimeout(
        () => reject(new Error(`Stockfish init timed out (${binaryPath})`)),
        INIT_TIMEOUT_MS,
      );
      engine.proc.once('error', (err) => {
        clearTimeout(timeout);
        reject(new Error(`Could not start Stockfish at "${binaryPath}": ${err.message}`));
      });
      engine.lineHandler = (line) => {
        if (line === 'uciok') {
          clearTimeout(timeout);
          engine.lineHandler = null;
          resolve();
        }
      };
      engine.send('uci');
    });
    engine.send('setoption name Threads value 1');
    engine.send('setoption name Hash value 64');
    await engine.sync();
    return engine;
  }

  private send(cmd: string): void {
    if (!this.dead) this.proc.stdin.write(`${cmd}\n`);
  }

  /** isready/readyok barrier */
  private sync(): Promise<void> {
    return new Promise((resolve, reject) => {
      if (this.dead) return reject(new Error('engine process died'));
      const timeout = setTimeout(() => reject(new Error('readyok timed out')), INIT_TIMEOUT_MS);
      this.lineHandler = (line) => {
        if (line === 'readyok') {
          clearTimeout(timeout);
          this.lineHandler = null;
          resolve();
        }
      };
      this.send('isready');
    });
  }

  async evaluate(fen: string, opts: EvaluateOptions): Promise<EvaluateResult> {
    if (this.dead) throw new Error('engine process died');
    const multiPv = Math.max(1, opts.multiPv ?? 1);
    this.send(`setoption name MultiPV value ${multiPv}`);
    this.send(
      `setoption name Skill Level value ${opts.skillLevel !== undefined ? opts.skillLevel : 20}`,
    );
    await this.sync();
    this.send(`position fen ${fen}`);

    const goParts = ['go'];
    if (opts.depth) goParts.push('depth', String(opts.depth));
    if (opts.movetimeMs) goParts.push('movetime', String(opts.movetimeMs));
    if (goParts.length === 1) goParts.push('depth', '12');

    return new Promise<EvaluateResult>((resolve, reject) => {
      const lines = new Map<number, EngineLineScore>();
      const timeout = setTimeout(() => {
        this.lineHandler = null;
        this.send('stop');
        reject(new Error('engine "go" timed out'));
      }, GO_TIMEOUT_MS);

      this.lineHandler = (line) => {
        if (line.startsWith('info ') && line.includes(' pv ')) {
          const parsed = parseInfoLine(line);
          if (parsed) {
            const existing = lines.get(parsed.multipv);
            if (!existing || parsed.depth >= existing.depth) lines.set(parsed.multipv, parsed);
          }
        } else if (line.startsWith('bestmove')) {
          clearTimeout(timeout);
          this.lineHandler = null;
          const bestUci = line.split(/\s+/)[1] ?? '(none)';
          resolve({
            bestUci,
            lines: [...lines.values()].sort((a, b) => a.multipv - b.multipv),
          });
        }
      };
      this.send(goParts.join(' '));
    });
  }

  quit(): void {
    try {
      this.send('quit');
      setTimeout(() => {
        if (!this.dead) this.proc.kill();
      }, 500).unref?.();
    } catch {
      /* already dead */
    }
  }
}

export function parseInfoLine(line: string): EngineLineScore | null {
  const tokens = line.split(/\s+/);
  let multipv = 1;
  let cp: number | undefined;
  let mate: number | undefined;
  let depth = 0;
  let pvUci = '';
  for (let i = 0; i < tokens.length; i += 1) {
    switch (tokens[i]) {
      case 'multipv':
        multipv = parseInt(tokens[i + 1]!, 10);
        break;
      case 'depth':
        depth = parseInt(tokens[i + 1]!, 10);
        break;
      case 'score':
        if (tokens[i + 1] === 'cp') cp = parseInt(tokens[i + 2]!, 10);
        else if (tokens[i + 1] === 'mate') mate = parseInt(tokens[i + 2]!, 10);
        break;
      case 'pv':
        pvUci = tokens[i + 1] ?? '';
        i = tokens.length;
        break;
      default:
        break;
    }
  }
  if (!pvUci || (cp === undefined && mate === undefined)) return null;
  return { multipv, cp, mate, pvUci, depth };
}
