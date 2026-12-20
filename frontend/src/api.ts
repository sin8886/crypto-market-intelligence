import type {
  BookMetrics,
  Candle,
  Overview,
  QualityResponse,
  RawReplayResponse,
  SymbolCode,
  TradeMetric,
} from "./types";

const apiBase = (import.meta.env.VITE_API_BASE_URL ?? "http://localhost:8000").replace(/\/$/, "");

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly code?: string,
  ) {
    super(message);
    this.name = "ApiError";
  }
}

async function request<T>(path: string, signal?: AbortSignal): Promise<T> {
  let response: Response;
  try {
    response = await fetch(`${apiBase}${path}`, { signal, headers: { Accept: "application/json" } });
  } catch (error) {
    if (error instanceof DOMException && error.name === "AbortError") throw error;
    throw new ApiError("Cannot reach the market API", 0);
  }
  if (!response.ok) {
    let message = `API request failed (${response.status})`;
    let code: string | undefined;
    try {
      const body = (await response.json()) as { message?: string; code?: string };
      message = body.message ?? message;
      code = body.code;
    } catch {
      // Keep the status message when the response is not JSON.
    }
    throw new ApiError(message, response.status, code);
  }
  return (await response.json()) as T;
}

export function loadOverview(signal?: AbortSignal) {
  return request<Overview>("/api/v1/overview", signal);
}

export function loadBook(symbol: SymbolCode, signal?: AbortSignal) {
  return request<BookMetrics>(`/api/v1/orderbook/${symbol}/latest`, signal);
}

export function loadTrades(symbol: SymbolCode, hours: number, signal?: AbortSignal) {
  const end = new Date();
  const start = new Date(end.getTime() - hours * 60 * 60 * 1000);
  const query = new URLSearchParams({
    start_time: start.toISOString(),
    end_time: end.toISOString(),
    symbol,
    window_type: "event_time",
    limit: "100",
    offset: "0",
  });
  return request<{ data: TradeMetric[]; has_more: boolean }>(`/api/v1/metrics/trades?${query}`, signal);
}

export async function loadKlines(symbol: SymbolCode, hours: number, signal?: AbortSignal) {
  const end = new Date();
  const start = new Date(end.getTime() - hours * 60 * 60 * 1000);
  const query = new URLSearchParams({
    start_time: start.toISOString(),
    end_time: end.toISOString(),
    symbol,
    event_type: "kline",
    limit: "1000",
    offset: "0",
  });
  const replay = await request<RawReplayResponse>(`/api/v1/replay/raw?${query}`, signal);
  const rawEvents = [...replay.events];
  let nextOffset = replay.next_offset;
  let pageCount = 1;
  while (replay.has_more && nextOffset !== null && pageCount < 5) {
    query.set("offset", String(nextOffset));
    const page = await request<RawReplayResponse>(`/api/v1/replay/raw?${query}`, signal);
    rawEvents.push(...page.events);
    nextOffset = page.next_offset;
    pageCount += 1;
    if (!page.has_more) break;
  }
  const candles = new Map<number, Candle>();
  for (const item of rawEvents) {
    try {
      const envelope = JSON.parse(item.record.raw_payload) as Record<string, unknown>;
      const event = (envelope.data ?? envelope) as Record<string, unknown>;
      const kline = event.k as Record<string, unknown> | undefined;
      if (event.e !== "kline" || !kline) continue;
      const time = Number(kline.t);
      const candle: Candle = {
        time,
        open: Number(kline.o),
        high: Number(kline.h),
        low: Number(kline.l),
        close: Number(kline.c),
        volume: Number(kline.v),
      };
      if (Number.isFinite(time) && Object.values(candle).every(Number.isFinite)) {
        candles.set(time, candle);
      }
    } catch {
      continue;
    }
  }
  return { data: [...candles.values()].sort((a, b) => a.time - b.time), total: replay.total };
}

export function loadQuality(signal?: AbortSignal) {
  return request<QualityResponse>("/api/v1/quality", signal);
}

export function websocketUrl() {
  const url = new URL(apiBase);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  url.pathname = "/ws/market";
  return url.toString();
}
