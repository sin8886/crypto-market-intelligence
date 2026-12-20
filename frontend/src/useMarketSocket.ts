import { useEffect, useRef, useState } from "react";
import type { BookMetrics, SymbolCode, TradeMetric } from "./types";
import { websocketUrl } from "./api";

export type SocketState = "connecting" | "connected" | "reconnecting" | "offline";

export function useMarketSocket(
  symbol: SymbolCode,
  onBook: (book: BookMetrics) => void,
  onTrade: (trade: TradeMetric) => void,
) {
  const [state, setState] = useState<SocketState>("connecting");
  const [lastMessageAt, setLastMessageAt] = useState<string | null>(null);
  const handlers = useRef({ onBook, onTrade });
  handlers.current = { onBook, onTrade };

  useEffect(() => {
    let socket: WebSocket | undefined;
    let retryTimer = 0;
    let stopped = false;
    let retry = 0;
    const connect = () => {
      if (stopped) return;
      setState(retry === 0 ? "connecting" : "reconnecting");
      socket = new WebSocket(websocketUrl());
      socket.onopen = () => setState("connected");
      socket.onmessage = (message) => {
        setLastMessageAt(new Date().toISOString());
        try {
          const event = JSON.parse(message.data) as { type: string; channels?: string[]; data?: unknown };
          if (event.type === "connected") {
            socket?.send(JSON.stringify({ action: "subscribe", channel: "book", symbol }));
            socket?.send(JSON.stringify({ action: "subscribe", channel: "trades", symbol }));
          } else if (event.type === "heartbeat") {
            socket?.send(JSON.stringify({ action: "pong", id: (event as { id?: string }).id }));
          } else if (event.type === "book" && event.data) {
            handlers.current.onBook(event.data as BookMetrics);
          } else if (event.type === "trades" && event.data) {
            handlers.current.onTrade(event.data as TradeMetric);
          }
        } catch {
          // Ignore malformed messages and keep the connection alive.
        }
      };
      socket.onclose = () => {
        if (stopped) return;
        retry += 1;
        setState("reconnecting");
        retryTimer = window.setTimeout(connect, Math.min(1000 * 2 ** Math.min(retry, 5), 30_000));
      };
      socket.onerror = () => socket?.close();
    };
    connect();
    return () => {
      stopped = true;
      window.clearTimeout(retryTimer);
      socket?.close();
      setState("offline");
    };
  }, [symbol]);

  return { state, lastMessageAt };
}
