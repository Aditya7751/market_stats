# ---- build stage ----
FROM ubuntu:24.04 AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
    g++ cmake ninja-build libssl-dev ca-certificates xz-utils \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
    && cmake --build build --target market_stats

# ---- runtime stage ----
FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends \
    libssl3t64 ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /src/build/market_stats .
COPY --from=build /src/build/frontend ./frontend
ENV PORT=9001 EXCHANGE=coinbase SYMBOLS=BTC-USD,ETH-USD,SOL-USD
EXPOSE 9001
# Hosts like Render/Fly/Railway inject $PORT. Set SYNTHETIC=1 for the offline demo feed.
CMD ["sh", "-c", "exec ./market_stats --port ${PORT} --exchange ${EXCHANGE} --symbols ${SYMBOLS} ${SYNTHETIC:+--synthetic}"]
