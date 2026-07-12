# chess-64-squares-worker

BullMQ consumer tier: Stockfish post-game analysis, bot moves, write-behind
persistence to Postgres, and clock/forfeit timer adjudication. No HTTP/WS
listeners except health/metrics on `WORKER_PORT` (default 3001). Scales
independently of the gateway tier — see
[../chess-64-squares-backend/ARCHITECTURE.md](../chess-64-squares-backend/ARCHITECTURE.md).

Requires the sibling `../chess-64-squares-shared` **installed and built**,
plus the Postgres/Redis infra from
`../chess-64-squares-backend/docker-compose.yml` (and its migrations).

## First-time setup (run in this folder)

```bash
cd ../chess-64-squares-shared && npm install && npm run build && cd ../chess-64-squares-worker
npm install
cp .env.example .env    # match POSTGRES_PORT with the backend's .env
```

Optional: install a native [Stockfish](https://stockfishchess.org/download/)
binary and set `STOCKFISH_PATH`. Without it, bot levels 3+ fall back to the
heuristic engine and analysis jobs fail with a clear message (the docker
image ships Stockfish at `/usr/games/stockfish`).

## Run

```bash
npm run start:dev    # watch mode — health/metrics on http://localhost:3001
# or
npm run build && npm start
```

Game/queue logic is covered by the shared package's test suite; run
`npm test` in `../chess-64-squares-shared`.
