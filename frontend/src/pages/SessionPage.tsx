import { useCallback, useEffect, useMemo, useState } from "react";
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
import { OrderEntry } from "../components/OrderEntry";
import { OrderHistory } from "../components/OrderHistory";
import { ErrorMessage, LoadingMessage } from "../components/StatusMessage";
import {
  errorMessage,
  formatCurrency,
  formatDate,
  formatPercent,
  instrumentSymbol,
} from "../lib/format";

function instrumentDailyReturn(
  session: SimulationSession,
  instrumentKey: string,
): number | null {
  const rawValue = session.daily_returns?.[instrumentKey];
  if (rawValue == null) return null;
  const value = Number(rawValue);
  return Number.isFinite(value) ? value : null;
}

function sortInstrumentsByDailyReturn(
  session: SimulationSession,
): SimulationSession["instruments"] {
  return [...session.instruments].sort((first, second) => {
    const firstReturn = instrumentDailyReturn(session, first.instrument_key);
    const secondReturn = instrumentDailyReturn(session, second.instrument_key);
    if (firstReturn === null) return secondReturn === null ? first.symbol.localeCompare(second.symbol) : 1;
    if (secondReturn === null) return -1;
    return secondReturn - firstReturn || first.symbol.localeCompare(second.symbol);
  });
}

function dailyReturnClass(value: number | null): string {
  if (value === null || value === 0) return "";
  return value > 0 ? "ticker-return-positive" : "ticker-return-negative";
}

function dailyReturnLabel(value: number | null): string {
  if (value === null) return "—";
  const formatted = formatPercent(value);
  return value > 0 ? `+${formatted}` : formatted;
}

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

  const refresh = useCallback(() => setRevision((value) => value + 1), []);

  useEffect(() => {
    if (!token || !sessionId) return;
    let active = true;
    setError(null);
    Promise.all([
      api.session(sessionId, token),
      api.orders(sessionId, token),
      api.executions(sessionId, token),
      api.snapshots(sessionId, token),
    ])
      .then(([currentSession, orderPage, executionPage, snapshotPage]) => {
        if (!active) return;
        setSession(currentSession);
        setOrders(orderPage.items);
        setExecutions(executionPage.items);
        setSnapshots(snapshotPage.items);
        const preferredInstrument =
          sortInstrumentsByDailyReturn(currentSession)[0]?.instrument_key ??
          currentSession.config.instrument_keys[0] ??
          "";
        setSelectedInstrument((current) =>
          currentSession.config.instrument_keys.includes(current)
            ? current
            : preferredInstrument,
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
  const tickerChoices = useMemo(
    () => (session ? sortInstrumentsByDailyReturn(session) : []),
    [session],
  );
  const equity = session?.latest_snapshot?.equity ?? session?.config.starting_cash ?? "0";
  const cash = session?.latest_snapshot?.cash ?? session?.config.starting_cash ?? "0";
  const selectedSymbol = session
    ? instrumentSymbol(session.instruments, selectedInstrument)
    : "Stock";
  const selectedReturn = session
    ? instrumentDailyReturn(session, selectedInstrument)
    : null;
  const currentBar = session?.current_market_data[selectedInstrument];
  const displayedBar = currentBar ?? marketHistory.at(-1);
  const latestOrder = orders.at(-1);
  const latestExecution = latestOrder
    ? executions.find(
        (execution) => execution.engine_order_id === latestOrder.engine_order_id,
      )
    : undefined;
  const eligibleOn =
    typeof latestOrder?.payload.eligible_on === "string"
      ? latestOrder.payload.eligible_on
      : null;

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

  if (loading) return <LoadingMessage label="Loading your market day…" />;
  if (error && !session) return <ErrorMessage message={error} />;
  if (!session) return <ErrorMessage message="This game could not be loaded." />;

  const currentDay = session.metrics.completed_sessions;
  const isRunning = session.status === "running";

  return (
    <div className="game-screen">
      <header className="game-header">
        <div>
          <Link className="game-back-link" to="/">← Game lobby</Link>
          <div className="game-session-title">
            <span className="game-level-mark">DAY {currentDay}</span>
            <div>
              <p className="eyebrow">MARKET CHALLENGE</p>
              <h1>{formatDate(session.config.start_date)} – {formatDate(session.config.end_date)}</h1>
              <p className="game-date-line">
                {session.current_date
                  ? `Market open · ${formatDate(session.current_date)}`
                  : "Your market day is ready"}
                <span className={`status-pill status-${session.status}`}>
                  {session.status}
                </span>
              </p>
            </div>
          </div>
        </div>
        <div className="game-session-actions">
          {session.status === "created" && (
            <button
              className="button button-primary"
              disabled={Boolean(busyAction)}
              onClick={() => void runAction("start")}
            >
              {busyAction === "start" ? "Starting…" : "Start game"}
            </button>
          )}
          {isRunning && (
            <>
              <button
                className="button button-primary game-advance-button"
                disabled={Boolean(busyAction)}
                onClick={() => void runAction("advance")}
              >
                {busyAction === "advance" ? "Opening next day…" : "Advance one day"}
                <span aria-hidden="true"> →</span>
              </button>
              <button
                className="button button-quiet button-small"
                disabled={Boolean(busyAction)}
                onClick={() => void runAction("pause")}
              >
                Pause
              </button>
            </>
          )}
          {session.status === "paused" && (
            <button
              className="button button-primary"
              disabled={Boolean(busyAction)}
              onClick={() => void runAction("resume")}
            >
              {busyAction === "resume" ? "Resuming…" : "Resume game"}
            </button>
          )}
        </div>
      </header>

      {error && <ErrorMessage message={error} />}

      <section className="game-scoreboard" aria-label="Your portfolio score">
        <article className="score-card score-card-equity">
          <span>Portfolio value <small>cash + stocks</small></span>
          <strong>{formatCurrency(equity)}</strong>
        </article>
        <article className="score-card">
          <span>Cash to spend</span>
          <strong>{formatCurrency(cash)}</strong>
        </article>
        <article className="score-card">
          <span>Your return <small>since the start</small></span>
          <strong>{formatPercent(session.metrics.total_return)}</strong>
        </article>
        <article className="score-card score-card-day">
          <span>Trading days</span>
          <strong>{currentDay}</strong>
        </article>
      </section>

      <div className="game-play-grid">
        <section className="game-market-card">
          <div className="game-market-heading">
            <div>
              <p className="eyebrow">YOUR MARKET WATCH</p>
              <h2>{selectedSymbol}</h2>
              <p>
                {currentBar
                  ? `Today’s close · ${formatCurrency(currentBar.close)}`
                  : displayedBar
                    ? `Last recorded close · ${formatCurrency(displayedBar.close)} · ${formatDate(
                        displayedBar.trade_date,
                      )}`
                    : "No recorded prices are available for this stock yet"}
              </p>
            </div>
            <label className="game-ticker-picker">
              <span>Stock · 1-day change</span>
              <select
                aria-label="Stock"
                className={dailyReturnClass(selectedReturn)}
                value={selectedInstrument}
                onChange={(event) => setSelectedInstrument(event.target.value)}
              >
                {tickerChoices.map((instrument) => {
                  const dailyReturn = instrumentDailyReturn(
                    session,
                    instrument.instrument_key,
                  );
                  return (
                  <option
                    value={instrument.instrument_key}
                    key={instrument.instrument_key}
                    className={dailyReturnClass(dailyReturn)}
                  >
                    {instrument.symbol} {dailyReturnLabel(dailyReturn)}
                  </option>
                  );
                })}
              </select>
            </label>
          </div>
          <LineChart
            title={`${selectedSymbol} share price`}
            data={priceHistory}
            className="game-price-chart"
            animate
          />
          {displayedBar && (
            <div className="game-price-strip">
              <span>Open <strong>{formatCurrency(displayedBar.open)}</strong></span>
              <span>High <strong>{formatCurrency(displayedBar.high)}</strong></span>
              <span>Low <strong>{formatCurrency(displayedBar.low)}</strong></span>
              <span>Close <strong>{formatCurrency(displayedBar.close)}</strong></span>
            </div>
          )}
          <div className="game-chart-caption">
            Earlier prices provide context; future market days stay hidden until
            you advance.
          </div>
        </section>

        <aside className="game-action-column">
          {isRunning && token ? (
            <OrderEntry
              session={session}
              instrumentKey={selectedInstrument}
              token={token}
              orders={orders}
              executions={executions}
              onSubmitted={refresh}
            />
          ) : (
            <section className="panel game-waiting-card">
              <p className="eyebrow">YOUR NEXT MOVE</p>
              <h2>
                {session.status === "finished"
                  ? "Challenge complete!"
                  : "The game is paused"}
              </h2>
              <p>
                {session.status === "finished"
                  ? "Your trades and results are saved below."
                  : "Resume the game when you’re ready to trade again."}
              </p>
              {latestOrder && (
                <div className="trade-result">
                  <div className="trade-result-heading">
                    <strong>
                      {latestOrder.side === "buy" ? "Buy" : "Sell"}{" "}
                      {instrumentSymbol(
                        session.instruments,
                        latestOrder.instrument_key,
                      )}
                    </strong>
                    <span
                      className={`status-pill status-${latestOrder.status}`}
                    >
                      {latestOrder.status === "pending"
                        ? "Waiting for next day"
                        : latestOrder.status}
                    </span>
                  </div>
                  {latestExecution ? (
                    <p>
                      Filled {latestExecution.quantity.toLocaleString()} shares
                      at <strong>{formatCurrency(latestExecution.price)}</strong>
                      {" "}on {formatDate(latestExecution.executed_at)}.
                    </p>
                  ) : latestOrder.status === "pending" ? (
                    <p>
                      Queued
                      {eligibleOn ? ` for ${formatDate(eligibleOn)}` : " for the next trading day"}.
                    </p>
                  ) : null}
                </div>
              )}
            </section>
          )}

          <section className="panel game-positions">
            <div className="game-panel-heading">
              <div><p className="eyebrow">WHAT YOU OWN</p><h2>Your stocks</h2></div>
              <span className="position-count">{session.positions.length}</span>
            </div>
            {session.positions.length === 0 ? (
              <p className="empty-positions">
                Your portfolio is empty. Buy a few shares to get started.
              </p>
            ) : (
              <ul>
                {session.positions.slice(0, 5).map((position) => (
                  <li key={position.instrument_key}>
                    <strong>{instrumentSymbol(session.instruments, position.instrument_key)}</strong>
                    <span>{position.quantity.toLocaleString()} shares</span>
                    <b>{formatCurrency(position.average_cost)}</b>
                  </li>
                ))}
                {session.positions.length > 5 && (
                  <li className="more-positions">
                    +{session.positions.length - 5} more in your portfolio
                  </li>
                )}
              </ul>
            )}
          </section>
        </aside>
      </div>

      {isRunning && (
        <div className="advance-hint">
          <span aria-hidden="true">💡</span>
          <p>
            <strong>What happens next?</strong> Advance one trading day to see
            your orders fill at the actual opening price.
          </p>
          <button
            className="button button-primary button-small"
            disabled={Boolean(busyAction)}
            onClick={() => void runAction("advance")}
          >
            {busyAction === "advance" ? "Advancing…" : "Next day"}
          </button>
        </div>
      )}

      <details className="game-details">
        <summary>Trade history, results & beginner tips</summary>
        <div className="game-detail-content">
          {token && (
            <OrderHistory
              sessionId={session.id}
              token={token}
              orders={orders}
              instruments={session.instruments}
              onChanged={refresh}
            />
          )}
          <section className="panel data-panel">
            <div className="panel-heading">
              <div><p className="eyebrow">COMPLETED TRADES</p><h2>Trade results</h2></div>
            </div>
            {executions.length === 0 ? (
              <p className="muted">
                When your order fills, you’ll see the share price and date here.
              </p>
            ) : (
              <div className="table-wrap">
                <table>
                  <thead>
                    <tr><th>Date</th><th>Stock</th><th>Action</th><th>Shares</th><th>Price</th><th>Fees</th></tr>
                  </thead>
                  <tbody>
                    {[...executions].reverse().map((execution) => (
                      <tr key={execution.id}>
                        <td>{formatDate(execution.executed_at)}</td>
                        <td>{instrumentSymbol(session.instruments, execution.instrument_key)}</td>
                        <td>{execution.side === "buy" ? "Bought" : "Sold"}</td>
                        <td>{execution.quantity.toLocaleString()}</td>
                        <td>{formatCurrency(execution.price)}</td>
                        <td>{formatCurrency(execution.fee)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>
          <div className="game-learn-grid">
            <article><strong>Buying shares</strong><p>A share is a tiny piece of a company. Buying shares means you own part of it.</p></article>
            <article><strong>Market orders</strong><p>Your order waits until the next trading day, then fills at that day’s opening price.</p></article>
            <article><strong>Portfolio value</strong><p>Your cash plus the current value of your stocks. It goes up and down as prices move.</p></article>
          </div>
          {session.status !== "finished" && (
            <button
              className="button button-quiet"
              disabled={Boolean(busyAction)}
              onClick={() => void runAction("finish")}
            >
              {busyAction === "finish" ? "Saving results…" : "Finish this challenge"}
            </button>
          )}
          <LineChart
            title="Portfolio value over time"
            data={equityHistory}
            tone="blue"
          />
        </div>
      </details>
    </div>
  );
}
