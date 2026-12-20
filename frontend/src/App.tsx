import { useCallback, useEffect, useMemo, useState } from "react";
import type { ReactNode } from "react";
import {
  Activity,
  AlertTriangle,
  ArrowDownRight,
  ArrowUpRight,
  BarChart3,
  Blocks,
  Clock3,
  Database,
  RefreshCw,
  ShieldCheck,
  Wifi,
  WifiOff,
} from "lucide-react";
import { ApiError, loadBook, loadKlines, loadOverview, loadQuality, loadTrades } from "./api";
import { useMarketSocket } from "./useMarketSocket";
import type { BookMetrics, Candle, Overview, QualityResponse, SymbolCode, TradeMetric } from "./types";

type RangeHours = 6 | 24;
type LoadState = "loading" | "ready" | "missing" | "error";

function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : "Unexpected request error";
}

function formatNumber(value: string | number | undefined, digits = 2) {
  if (value === undefined || value === "") return "—";
  const number = Number(value);
  return Number.isFinite(number)
    ? new Intl.NumberFormat("en-US", { maximumFractionDigits: digits }).format(number)
    : "—";
}

function formatTime(value?: string | null) {
  if (!value) return "—";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? "—" : date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function ageSeconds(value?: string) {
  if (!value) return Number.POSITIVE_INFINITY;
  const timestamp = Date.parse(value);
  return Number.isFinite(timestamp) ? Math.max(0, (Date.now() - timestamp) / 1000) : Number.POSITIVE_INFINITY;
}

export default function App() {
  const [symbol, setSymbol] = useState<SymbolCode>("BTCUSDT");
  const [range, setRange] = useState<RangeHours>(24);
  const [overview, setOverview] = useState<Overview | null>(null);
  const [book, setBook] = useState<BookMetrics | null>(null);
  const [trades, setTrades] = useState<TradeMetric[]>([]);
  const [candles, setCandles] = useState<Candle[]>([]);
  const [quality, setQuality] = useState<QualityResponse | null>(null);
  const [states, setStates] = useState({ overview: "loading" as LoadState, book: "loading" as LoadState, trades: "loading" as LoadState, candles: "loading" as LoadState, quality: "loading" as LoadState });
  const [errors, setErrors] = useState<Record<string, string>>({});
  const [refreshedAt, setRefreshedAt] = useState<string | null>(null);

  const refresh = useCallback(async () => {
    const fetchOne = async <T,>(key: keyof typeof states, request: Promise<T>, receive: (value: T) => void, isMissing = (_value: T) => false) => {
      try {
        const value = await request;
        receive(value);
        setStates((current) => ({ ...current, [key]: isMissing(value) ? "missing" : "ready" }));
        setErrors((current) => ({ ...current, [key]: "" }));
      } catch (error) {
        const missing = error instanceof ApiError && error.status === 404;
        setStates((current) => ({ ...current, [key]: missing ? "missing" : "error" }));
        setErrors((current) => ({ ...current, [key]: errorMessage(error) }));
        if (missing && key === "book") setBook(null);
        if (missing && key === "candles") setCandles([]);
      }
    };

    await Promise.all([
      fetchOne("overview", loadOverview(), setOverview),
      fetchOne("book", loadBook(symbol), setBook),
      fetchOne("trades", loadTrades(symbol, range), (response) => setTrades(response.data)),
      fetchOne("candles", loadKlines(symbol, range), (response) => setCandles(response.data), (response) => response.data.length === 0),
      fetchOne("quality", loadQuality(), setQuality),
    ]);
    setRefreshedAt(new Date().toISOString());
  }, [range, symbol]);

  useEffect(() => {
    void refresh();
    const timer = window.setInterval(() => void refresh(), 30_000);
    return () => window.clearInterval(timer);
  }, [refresh]);

  const socket = useMarketSocket(
    symbol,
    (nextBook) => setBook(nextBook),
    (nextTrade) => setTrades((current) => {
      const remaining = current.filter((item) => !(item.symbol === nextTrade.symbol && item.window_type === nextTrade.window_type && item.window_start === nextTrade.window_start));
      return [...remaining, nextTrade].sort((a, b) => a.window_start.localeCompare(b.window_start)).slice(-100);
    }),
  );

  const latestMetric = useMemo(() => trades.at(-1), [trades]);
  const quoteVolume = useMemo(() => trades.reduce((sum, item) => sum + Number(item.quote_volume || 0), 0), [trades]);
  const tradeCount = useMemo(() => trades.reduce((sum, item) => sum + item.trade_count, 0), [trades]);
  const bookAge = ageSeconds(book?.received_at);
  const bookHealth = !book ? "missing" : Number(book.best_bid_price) >= Number(book.best_ask_price) ? "invalid" : bookAge > 60 ? "stale" : "healthy";

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <a className="brand" href="#top" aria-label="Crypto Market Intelligence home">
          <span className="brand-mark"><Activity size={20} /></span>
          <span><strong>Market</strong><small>INTELLIGENCE</small></span>
        </a>
        <div className="nav-caption">WORKSPACE</div>
        <a className="nav-item active" href="#overview"><BarChart3 size={17} /> Overview</a>
        <a className="nav-item" href="#orderbook"><Blocks size={17} /> Order book</a>
        <a className="nav-item" href="#history"><Clock3 size={17} /> History</a>
        <div className="sidebar-bottom">
          <div className="side-health"><span className={`health-dot ${socket.state === "connected" ? "green" : "amber"}`} /> Live stream {socket.state}</div>
          <small>LOCAL MARKET DATA</small>
        </div>
      </aside>

      <main className="main-content" id="top">
        <header className="topbar">
          <div className="breadcrumb">Workspace <span>/</span> <strong>Market overview</strong></div>
          <div className="top-actions">
            <span className={`connection-pill ${socket.state === "connected" ? "connected" : "disconnected"}`}>
              {socket.state === "connected" ? <Wifi size={14} /> : <WifiOff size={14} />}
              {socket.state === "connected" ? "STREAM LIVE" : socket.state.toUpperCase()}
            </span>
            <button className="icon-button" onClick={() => void refresh()} aria-label="Refresh data"><RefreshCw size={16} /></button>
            <span className="avatar">CM</span>
          </div>
        </header>

        <div className="page-wrap">
          <section className="page-heading" id="overview">
            <div>
              <div className="eyebrow"><span className="live-pulse" /> MARKET INTELLIGENCE / SPOT</div>
              <h1>Market overview</h1>
              <p>Real-time market structure and historical flow, backed by your local data platform.</p>
            </div>
            <div className="heading-controls">
              <div className="segmented" aria-label="Select trading pair">
                {(["BTCUSDT", "ETHUSDT"] as const).map((item) => <button key={item} className={symbol === item ? "selected" : ""} onClick={() => setSymbol(item)}>{item.replace("USDT", " / USDT")}</button>)}
              </div>
              <div className="segmented range-control" aria-label="Select history range">
                {([6, 24] as const).map((hours) => <button key={hours} className={range === hours ? "selected" : ""} onClick={() => setRange(hours)}>{hours === 6 ? "6H" : "24H"}</button>)}
              </div>
            </div>
          </section>

          {(Object.values(errors).some(Boolean)) && <div className="banner error-banner"><AlertTriangle size={17} /><div><strong>Some data could not be loaded.</strong><span>{Object.entries(errors).filter(([, value]) => value).map(([key, value]) => `${key}: ${value}`).join(" · ")}</span></div></div>}

          <section className="stat-grid">
            <StatCard label="MID PRICE" value={formatNumber(book?.mid_price, 4)} unit="USDT" accent="blue" footer={book ? `Microprice ${formatNumber(book.microprice, 4)}` : "Waiting for a trusted book snapshot"} />
            <StatCard label="SPREAD" value={formatNumber(book?.spread, 4)} unit="USDT" accent="violet" footer={book ? `Best bid ${formatNumber(book.best_bid_price, 4)} · ask ${formatNumber(book.best_ask_price, 4)}` : "Best bid / ask unavailable"} />
            <StatCard label="QUOTE VOLUME" value={formatNumber(quoteVolume, 2)} unit="USDT" accent="cyan" footer={`${formatNumber(tradeCount, 0)} trades in ${range}H history`} />
            <StatCard label="CVD" value={formatNumber(latestMetric?.cvd, 5)} unit="BASE" accent="orange" footer={latestMetric ? `Latest ${latestMetric.window_type.replace("_", " ")} window` : "No trade windows in selected range"} />
          </section>

          <section className="content-grid">
            <article className="panel chart-panel">
              <PanelHeading title="Price action" subtitle="Archived exchange klines" right={<span className="panel-tag">1M · {range}H</span>} />
              {states.candles === "loading" ? <LoadingState label="Loading candles" /> : candles.length ? <CandleChart candles={candles} /> : <EmptyState title="Kline data unavailable" detail={errors.candles || "No archived Kline events were found for this symbol and period."} />}
              <div className="chart-legend"><span><i className="legend-green" /> Bullish</span><span><i className="legend-red" /> Bearish</span><span className="chart-source"><Database size={13} /> RAW archive via API</span></div>
            </article>

            <article className="panel health-panel">
              <PanelHeading title="Data health" subtitle="Pipeline and freshness" right={<ShieldCheck size={17} className="muted-icon" />} />
              <HealthRow label="Market API" value={states.overview === "ready" ? "Connected" : states.overview === "loading" ? "Checking" : "Unavailable"} state={states.overview === "ready" ? "good" : states.overview === "loading" ? "pending" : "bad"} detail={overview ? `Updated ${formatTime(refreshedAt)}` : errors.overview || "Waiting for API"} />
              <HealthRow label="ClickHouse" value={overview?.clickhouse === "connected" ? "Connected" : "Unknown"} state={overview?.clickhouse === "connected" ? "good" : "pending"} detail="Read-only analytics store" />
              <HealthRow label="Order book" value={bookHealth === "healthy" ? "Valid" : bookHealth === "missing" ? "Missing" : bookHealth === "stale" ? "Stale" : "Invalid"} state={bookHealth === "healthy" ? "good" : bookHealth === "missing" ? "pending" : "bad"} detail={book ? `Last update ${formatTime(book.received_at)}` : "No trusted snapshot available"} />
              <HealthRow label="WebSocket" value={socket.state === "connected" ? "Connected" : socket.state === "reconnecting" ? "Reconnecting" : "Offline"} state={socket.state === "connected" ? "good" : "pending"} detail={socket.lastMessageAt ? `Last message ${formatTime(socket.lastMessageAt)}` : "Waiting for stream messages"} />
              <div className="quality-total"><span>Audited quality issues</span><strong>{quality ? quality.total : "—"}</strong></div>
              {quality && quality.by_code.length > 0 && <div className="quality-codes">{quality.by_code.slice(0, 4).map((item) => <span key={item.issue_code}>{item.issue_code}<b>{item.count}</b></span>)}</div>}
              {states.quality === "error" && <div className="inline-state">Quality status unavailable</div>}
            </article>
          </section>

          <section className="content-grid lower-grid">
            <article className="panel dom-panel" id="orderbook">
              <PanelHeading title="Order book" subtitle="Simplified top of book" right={<span className={`status-chip ${bookHealth}`}>{bookHealth}</span>} />
              {book ? <>
                <div className="dom-labels"><span>PRICE <small>USDT</small></span><span>SIZE <small>{symbol.replace("USDT", "")}</small></span></div>
                <DepthRow side="ask" price={book.best_ask_price} size={book.best_ask_quantity} max={Math.max(Number(book.best_ask_quantity), Number(book.best_bid_quantity))} />
                <div className="spread-row"><span>Spread</span><strong>{formatNumber(book.spread, 6)}</strong><span>Mid {formatNumber(book.mid_price, 6)}</span></div>
                <DepthRow side="bid" price={book.best_bid_price} size={book.best_bid_quantity} max={Math.max(Number(book.best_ask_quantity), Number(book.best_bid_quantity))} />
                <div className="dom-summary"><span>Bid depth <b>{formatNumber(book.bid_depth, 4)}</b></span><span>Ask depth <b>{formatNumber(book.ask_depth, 4)}</b></span></div>
                <div className="imbalance"><span>Depth imbalance</span><div className="imbalance-track"><i style={{ width: `${Math.max(0, Math.min(100, (Number(book.depth_imbalance) + 1) * 50))}%` }} /></div><b>{formatNumber(book.depth_imbalance, 4)}</b></div>
              </> : states.book === "loading" ? <LoadingState label="Loading trusted order book" /> : <EmptyState title="Order book missing" detail={errors.book || "No trusted snapshot has been published for this symbol."} />}
            </article>

            <article className="panel history-panel" id="history">
              <PanelHeading title="Trade windows" subtitle={`Event-time metrics · last ${range} hours`} right={<span className="panel-tag">{trades.length} WINDOWS</span>} />
              {states.trades === "loading" ? <LoadingState label="Loading trade history" /> : trades.length ? <div className="table-wrap"><table><thead><tr><th>WINDOW</th><th>TRADES</th><th>VOLUME</th><th>DELTA</th><th>CVD</th></tr></thead><tbody>{trades.slice(-8).reverse().map((trade) => <tr key={`${trade.window_start}-${trade.window_type}`}><td>{formatTime(trade.window_start)}</td><td>{formatNumber(trade.trade_count, 0)}</td><td>{formatNumber(trade.quote_volume, 4)}</td><td className={Number(trade.delta_quantity) >= 0 ? "positive" : "negative"}>{Number(trade.delta_quantity) >= 0 ? <ArrowUpRight size={13} /> : <ArrowDownRight size={13} />}{formatNumber(trade.delta_quantity, 5)}</td><td>{formatNumber(trade.cvd, 5)}</td></tr>)}</tbody></table></div> : <EmptyState title="No trade history" detail={errors.trades || "No event-time windows exist in the selected period."} />}
              <div className="history-footer"><span><span className="health-dot green" /> Historical data from ClickHouse</span><span>Refreshed {formatTime(refreshedAt)}</span></div>
            </article>
          </section>

          <footer className="page-footer"><span>CRYPTO MARKET INTELLIGENCE <i>·</i> LOCAL DEMO</span><span>API {states.overview === "ready" ? "ONLINE" : states.overview.toUpperCase()} <i>·</i> {new Date().toLocaleDateString()}</span></footer>
        </div>
      </main>
    </div>
  );
}

function StatCard({ label, value, unit, footer, accent }: { label: string; value: string; unit: string; footer: string; accent: string }) {
  return <article className={`stat-card ${accent}`}><div className="stat-label">{label}</div><div className="stat-value">{value}<small>{unit}</small></div><div className="stat-footer">{footer}</div></article>;
}

function PanelHeading({ title, subtitle, right }: { title: string; subtitle: string; right?: ReactNode }) {
  return <div className="panel-heading"><div><h2>{title}</h2><p>{subtitle}</p></div>{right}</div>;
}

function HealthRow({ label, value, state, detail }: { label: string; value: string; state: string; detail: string }) {
  return <div className="health-row"><span className={`health-dot ${state}`} /><div className="health-copy"><strong>{label}</strong><small>{detail}</small></div><b className={`health-value ${state}`}>{value}</b></div>;
}

function DepthRow({ side, price, size, max }: { side: "bid" | "ask"; price: string; size: string; max: number }) {
  const width = max > 0 ? Math.max(3, Math.min(100, Number(size) / max * 100)) : 0;
  return <div className={`depth-row ${side}`}><i style={{ width: `${width}%` }} /><strong>{formatNumber(price, 6)}</strong><span>{formatNumber(size, 6)}</span></div>;
}

function EmptyState({ title, detail }: { title: string; detail: string }) {
  return <div className="empty-state"><Database size={22} /><strong>{title}</strong><span>{detail}</span></div>;
}

function LoadingState({ label }: { label: string }) {
  return <div className="loading-state"><span className="spinner" />{label}</div>;
}

function CandleChart({ candles }: { candles: Candle[] }) {
  const width = 760;
  const height = 270;
  const padding = { left: 12, right: 56, top: 16, bottom: 25 };
  const prices = candles.flatMap((candle) => [candle.high, candle.low]);
  const minimum = Math.min(...prices);
  const maximum = Math.max(...prices);
  const spread = maximum - minimum || maximum * 0.001 || 1;
  const top = minimum - spread * 0.04;
  const bottom = maximum + spread * 0.04;
  const volumeHeight = 22;
  const plotHeight = height - padding.top - padding.bottom - volumeHeight;
  const plotWidth = width - padding.left - padding.right;
  const y = (price: number) => padding.top + ((bottom - price) / (bottom - top)) * plotHeight;
  const step = plotWidth / candles.length;
  const bodyWidth = Math.max(2, Math.min(12, step * 0.58));
  const volumeMax = Math.max(...candles.map((candle) => candle.volume), 1);
  const volumeBottom = height - padding.bottom;
  return <div className="candle-chart"><svg viewBox={`0 0 ${width} ${height}`} role="img" aria-label={`${candles.length} exchange candlesticks`}>
    {[0, 1, 2, 3].map((line) => {
      const price = bottom - ((bottom - top) * line) / 3;
      const lineY = padding.top + (plotHeight * line) / 3;
      return <g key={line}><line x1={padding.left} x2={width - padding.right + 4} y1={lineY} y2={lineY} className="grid-line" /><text x={width - padding.right + 9} y={lineY + 4} className="axis-label">{formatNumber(price, 2)}</text></g>;
    })}
    {candles.map((candle, index) => {
      const x = padding.left + step * index + step / 2;
      const bullish = candle.close >= candle.open;
      const yOpen = y(candle.open);
      const yClose = y(candle.close);
      const bodyHeight = Math.max(1.5, Math.abs(yClose - yOpen));
      return <g key={candle.time} className={bullish ? "candle-up" : "candle-down"}>
        <line x1={x} x2={x} y1={y(candle.high)} y2={y(candle.low)} className="wick" />
        <rect x={x - bodyWidth / 2} y={Math.min(yOpen, yClose)} width={bodyWidth} height={bodyHeight} rx="1" className="candle-body" />
      </g>;
    })}
    {candles.map((candle, index) => {
      const x = padding.left + step * index + step / 2;
      const barHeight = Math.max(1, (candle.volume / volumeMax) * volumeHeight);
      return <rect key={`volume-${candle.time}`} x={x - bodyWidth / 2} y={volumeBottom - barHeight} width={bodyWidth} height={barHeight} rx="1" className="volume-bar" />;
    })}
    <text x={padding.left} y={height - 5} className="axis-label">{new Date(candles[0].time).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })}</text>
    <text x={width - padding.right - 18} y={height - 5} className="axis-label">{new Date(candles.at(-1)!.time).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })}</text>
  </svg>
  <div className="candle-count"><Activity size={13} /> {candles.length} candles</div>
  </div>;
}
