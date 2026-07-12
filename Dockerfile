# chess-64-squares-worker — standalone build (includes native Stockfish).
# Build context = the PARENT directory holding the sibling project folders:
#   docker build -f chess-64-squares-worker/Dockerfile ..
FROM node:22-slim AS build
WORKDIR /app

COPY chess-64-squares-shared chess-64-squares-shared
RUN cd chess-64-squares-shared && npm install && npm run build

COPY chess-64-squares-worker chess-64-squares-worker
RUN cd chess-64-squares-worker && npm install && npm run build \
 && npm prune --omit=dev

FROM node:22-slim
ENV NODE_ENV=production
RUN apt-get update \
 && apt-get install -y --no-install-recommends stockfish \
 && rm -rf /var/lib/apt/lists/*
ENV STOCKFISH_PATH=/usr/games/stockfish
WORKDIR /app
COPY --from=build /app /app
WORKDIR /app/chess-64-squares-worker
EXPOSE 3001
CMD ["node", "dist/main.js"]
