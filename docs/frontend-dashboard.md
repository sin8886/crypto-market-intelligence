# Market dashboard (Day 40-42)

The React + TypeScript dashboard uses the existing FastAPI and WebSocket
services. It shows BTCUSDT/ETHUSDT switching, trusted top-of-book metrics,
event-time trade windows, RAW archived Binance candles, service freshness, and
quality-audit counts. Missing Kline archive data, missing books, invalid
crossed books, stale books, API errors, and WebSocket reconnects are visible in
the page.

## Run locally in WSL

Use Node.js 22.12 or newer. From the repository root:

```bash
cd frontend
npm install
npm run dev
```

In another terminal, start the API from the repository root:

```bash
source .venv/bin/activate
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 PYTHONPATH=src \
  uvicorn crypto_platform.api.main:app --app-dir src --host 0.0.0.0 --port 8000
```

Open <http://localhost:5173>. The frontend defaults to `http://localhost:8000`;
set `VITE_API_BASE_URL` before starting Vite to use another API address. The API
allows browser requests from `http://localhost:5173` and
`http://127.0.0.1:5173` by default. Override this with a comma-separated
`API_CORS_ORIGINS` value when using another local origin.

## Data sources

- Overview and quality status: ClickHouse-backed REST endpoints.
- Price and simplified DOM: latest trusted order-book REST snapshot, updated
  from the market WebSocket when available.
- Trade windows: event-time metrics from ClickHouse and the market WebSocket.
- Candles: raw Binance Kline messages from the committed RAW archive via
  `/api/v1/replay/raw`; the browser groups those archived Kline payloads into
  candle fields. No synthetic candle data is generated.

Build the production bundle with:

```bash
npm run build
```
