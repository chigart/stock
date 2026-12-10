import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Link, useParams } from "react-router-dom";
import { api } from "../api/client";
import type {
  DailyBar,
  Execution,
  Order,
  SimulationSession,
  Snapshot,
} from "../api/types";
import { useAuth } from "../auth/AuthContext";
import { LineChart, type ChartPoint } from "../components/LineChart";
import { MetricCard } from "../components/MetricCard";
import { OrderEntry } from "../components/OrderEntry";
import { OrderHistory } from "../components/OrderHistory";
import {
  EmptyState,
  ErrorMessage,
  LoadingMessage,
} from "../components/StatusMessage";
import {
  errorMessage,
  formatCurrency,
  formatDate,
  formatPercent,
} from "../lib/format";

export function SessionPage() {
  const { sessionId = "" } = useParams();
  const { token } = useAuth();
  const [session, setSession] = useState<SimulationSession | null>(null);
  const [orders, setOrders] = useState<Order[]>([]);
  const [executions, setExecutions] = useState<Execution[]>([]);
  const [snapshots, setSnapshots] = useState<Snapshot[]>([]);
  const [selectedInstrument, setSelectedInstrument] = useState("");
  const [marketHistory, setMarketHistory] = useState<DailyBar[]>([]);
  const [loading, setLoading] = useState(true);
  const [busyAction, setBusyAction] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [revision, setRevision] = useState(0);
  const loadedSessionId = useRef<string | null>(null);

  const refresh = useCallback(() => setRevision((value) => value + 1), []);

  useEffect(() => {
    if (!token || !sessionId) return;
    let active = true;
    if (loadedSessionId.current !== sessionId) setLoading(true);
    setError(null);
    Promise.all([
      api.session(sessionId, token),
      api.orders(sessionId, token),
      api.executions(sessionId, token),
      api.snapshots(sessionId, token),
    ])
      .then(([currentSession, orderPage, executionPage, snapshotPage]) => {
        if (!active) return;
        loadedSessionId.current = sessionId;
        setSession(currentSession);
        setOrders(orderPage.items);
        setExecutions(executionPage.items);
        setSnapshots(snapshotPage.items);
        setSelectedInstrument((current) =>
          currentSession.config.instrument_keys.includes(current)
            ? current
            : currentSession.config.instrument_keys[0] ?? "",
        );
      })
      .catch((reason: unknown) => {
        if (active) setError(errorMessage(reason));
      })
      .finally(() => {
        if (active) setLoading(false);
      });
    return () => {
      active = false;
    };
  }, [revision, sessionId, token]);

  useEffect(() => {
    if (!token || !session || !selectedInstrument) return;
    let active = true;
    setMarketHistory([]);
    api
      .allMarketData(session.id, selectedInstrument, token)
      .then((bars) => {
        if (active) setMarketHistory(bars);
      })
      .catch((reason: unknown) => {
        if (active) setError(errorMessage(reason));
      });
    return () => {
      active = false;
    };
  }, [revision, selectedInstrument, session, token]);

  const priceHistory: ChartPoint[] = useMemo(
    () =>
      marketHistory.map((bar) => ({
        date: bar.trade_date,
        value: Number(bar.close),
      })),
    [marketHistory],
  );
  const equityHistory: ChartPoint[] = snapshots.map((snapshot) => ({
    date: snapshot.trade_date,
    value: Number(snapshot.equity),
  }));
  const returnsHistory: ChartPoint[] = snapshots.map((snapshot) => ({
    date: snapshot.trade_date,
    value: Number(snapshot.daily_return),
  }));

  async function runAction(action: "start" | "pause" | "resume" | "advance" | "finish") {
    if (!token) return;
    setBusyAction(action);
    setError(null);
    try {
      await api.lifecycle(sessionId, action, token);
      refresh();
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setBusyAction(null);
    }
  }

  if (loading) return <LoadingMessage label="Recovering simulation state…" />;
  if (error && !session) return <ErrorMessage message={error} />;
  if (!session) return <EmptyState title="Simulation unavailable" description="This simulation could not be loaded." />;

  const currentBar = session.current_market_data[selectedInstrument];
  const snapshot = session.latest_snapshot;
  const cash = snapshot?.cash ?? session.config.starting_cash;
  const equity = snapshot?.equity ?? session.config.starting_cash;
  const currentDate = session.current_date;

  return (
    <>
      <section className="page-heading session-heading">
        <div>
          <Link className="back-link" to={`/portfolios/${session.portfolio_id}`}>
            ← Portfolio
          </Link>
          <p className="eyebrow">HISTORICAL SIMULATION</p>
          <h1>{session.config.instrument_keys.join(", ")}</h1>
          <p className="page-subtitle">
            {session.config.start_date} — {session.config.end_date} ·{" "}
            {currentDate ? `Current date ${formatDate(currentDate)}` : "Clock not started"}
          </p>
        </div>
        <div className="session-controls">
          {session.status === "created" && (
            <button className="button button-primary" disabled={Boolean(busyAction)} onClick={() => void runAction("start")}>
              {busyAction === "start" ? "Starting…" : "Start"}
            </button>
          )}
          {session.status === "running" && (
            <>
              <button className="button button-primary" disabled={Boolean(busyAction)} onClick={() => void runAction("advance")}>
                {busyAction === "advance" ? "Advancing…" : "Advance one day"}
              </button>
              <button className="button button-secondary" disabled={Boolean(busyAction)} onClick={() => void runAction("pause")}>
                {busyAction === "pause" ? "Pausing…" : "Pause"}
              </button>
            </>
          )}
          {session.status === "paused" && (
            <button className="button button-primary" disabled={Boolean(busyAction)} onClick={() => void runAction("resume")}>
              {busyAction === "resume" ? "Resuming…" : "Resume"}
            </button>
          )}
          {session.status !== "finished" && (
            <button className="button button-quiet" disabled={Boolean(busyAction)} onClick={() => void runAction("finish")}>
              {busyAction === "finish" ? "Finishing…" : "Finish"}
            </button>
          )}
          <span className={`status-pill status-${session.status}`}>{session.status}</span>
        </div>
      </section>
      {error && <ErrorMessage message={error} />}
      <section className="metric-grid metric-grid-five">
        <MetricCard label="Equity" value={formatCurrency(equity)} />
        <MetricCard label="Available cash" value={formatCurrency(cash)} />
        <MetricCard label="Market value" value={formatCurrency(snapshot?.market_value ?? "0")} />
        <MetricCard label="Total return" value={formatPercent(session.metrics.total_return)} />
        <MetricCard label="Max drawdown" value={formatPercent(session.metrics.maximum_drawdown)} />
      </section>
      <section className="market-panel panel">
        <div className="panel-heading">
          <div><p className="eyebrow">MARKET DATA</p><h2>Observed price history</h2></div>
          <label className="instrument-picker">
            Instrument
            <select value={selectedInstrument} onChange={(event) => setSelectedInstrument(event.target.value)}>
              {session.config.instrument_keys.map((key) => <option key={key} value={key}>{key}</option>)}
            </select>
          </label>
        </div>
        {currentDate ? (
          <div className="ohlcv-strip">
            {[
              ["Open", currentBar?.open],
              ["High", currentBar?.high],
              ["Low", currentBar?.low],
              ["Close", currentBar?.close],
              ["Volume", currentBar?.volume],
            ].map(([label, value]) => (
              <div key={label}>
                <span>{label}</span>
                <strong>{value === undefined ? "No bar" : label === "Volume" ? Number(value).toLocaleString() : formatCurrency(value)}</strong>
              </div>
            ))}
            <small>As of {formatDate(currentDate)} · only observed sessions are shown</small>
          </div>
        ) : (
          <p className="muted">Start and advance the simulation to reveal observed market data.</p>
        )}
      </section>
      <div className="content-grid">
        <LineChart title={`${selectedInstrument} close`} data={priceHistory} />
        <LineChart title="Portfolio equity" data={equityHistory} tone="blue" />
      </div>
      <LineChart title="Daily return" data={returnsHistory} kind="percent" tone="warning" />
      <section className="trading-grid">
        {session.status === "running" && token && (
          <OrderEntry session={session} token={token} onSubmitted={refresh} />
        )}
        {session.status !== "running" && (
          <div className="panel data-panel">
            <p className="eyebrow">ORDER TICKET</p>
            <h2>Trading is {session.status}</h2>
            <p className="muted">Orders can be submitted only while the simulation is running.</p>
          </div>
        )}
        <section className="panel data-panel position-panel">
          <div className="panel-heading"><div><p className="eyebrow">PORTFOLIO</p><h2>Open positions</h2></div></div>
          {session.positions.length === 0 ? (
            <p className="muted">No open positions yet.</p>
          ) : (
            <div className="table-wrap">
              <table>
                <thead><tr><th>Instrument</th><th>Quantity</th><th>Average cost</th></tr></thead>
                <tbody>
                  {session.positions.map((position) => (
                    <tr key={position.instrument_key}>
                      <td>{position.instrument_key}</td>
                      <td>{position.quantity.toLocaleString()}</td>
                      <td>{formatCurrency(position.average_cost)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      </section>
      {token && (
        <OrderHistory
          sessionId={session.id}
          token={token}
          orders={orders}
          onChanged={refresh}
        />
      )}
      <section className="panel data-panel">
        <div className="panel-heading"><div><p className="eyebrow">EXECUTION LOG</p><h2>Executions</h2></div></div>
        {executions.length === 0 ? (
          <p className="muted">No orders have executed yet.</p>
        ) : (
          <div className="table-wrap">
            <table>
              <thead><tr><th>Date</th><th>Order</th><th>Instrument</th><th>Side</th><th>Quantity</th><th>Price</th><th>Fee</th><th>Slippage</th></tr></thead>
              <tbody>
                {executions.map((execution) => (
                  <tr key={execution.id}>
                    <td>{formatDate(execution.executed_at)}</td>
                    <td>{execution.engine_order_id}</td>
                    <td>{execution.instrument_key}</td>
                    <td>{execution.side}</td>
                    <td>{execution.quantity.toLocaleString()}</td>
                    <td>{formatCurrency(execution.price)}</td>
                    <td>{formatCurrency(execution.fee)}</td>
                    <td>{formatCurrency(execution.slippage)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        <p className="table-footnote">Showing up to 100 executions from the API.</p>
      </section>
    </>
  );
}
