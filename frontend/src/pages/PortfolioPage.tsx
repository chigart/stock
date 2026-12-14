import { useCallback, useEffect, useState, type FormEvent } from "react";
import { Link, useParams } from "react-router-dom";
import { api } from "../api/client";
import type {
  Portfolio,
  PortfolioPerformance,
  SimulationListItem,
} from "../api/types";
import { useAuth } from "../auth/AuthContext";
import { LineChart, type ChartPoint } from "../components/LineChart";
import { MetricCard } from "../components/MetricCard";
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
  instrumentSymbol,
} from "../lib/format";

export function PortfolioPage() {
  const { portfolioId = "" } = useParams();
  const { token } = useAuth();
  const [portfolio, setPortfolio] = useState<Portfolio | null>(null);
  const [performance, setPerformance] = useState<PortfolioPerformance | null>(null);
  const [sessions, setSessions] = useState<SimulationListItem[]>([]);
  const [name, setName] = useState("");
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async () => {
    if (!token || !portfolioId) return;
    setLoading(true);
    setError(null);
    try {
      const [portfolioResult, performanceResult, sessionResult] = await Promise.all([
        api.portfolio(portfolioId, token),
        api.portfolioPerformance(portfolioId, token),
        api.sessions(token),
      ]);
      setPortfolio(portfolioResult);
      setName(portfolioResult.name);
      setPerformance(performanceResult);
      setSessions(
        sessionResult.items.filter((session) => session.portfolio_id === portfolioId),
      );
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setLoading(false);
    }
  }, [portfolioId, token]);

  useEffect(() => {
    void load();
  }, [load]);

  async function handleRename(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!token || !portfolio) return;
    setSaving(true);
    setError(null);
    try {
      const updated = await api.updatePortfolio(portfolio.id, { name: name.trim() }, token);
      setPortfolio(updated);
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setSaving(false);
    }
  }

  if (loading) return <LoadingMessage label="Loading portfolio…" />;
  if (error && !portfolio) return <ErrorMessage message={error} />;
  if (!portfolio) return <EmptyState title="Portfolio unavailable" description="This portfolio could not be found." />;

  const equityHistory: ChartPoint[] = (performance?.items ?? []).map((item) => ({
    date: item.trade_date,
    value: Number(item.equity),
  }));
  const returnHistory: ChartPoint[] = (performance?.items ?? []).map((item) => ({
    date: item.trade_date,
    value: Number(item.daily_return),
  }));

  return (
    <>
      <section className="page-heading">
        <div>
          <Link className="back-link" to="/">← Overview</Link>
          <p className="eyebrow">PORTFOLIO</p>
          <h1>{portfolio.name}</h1>
          <p className="page-subtitle">
            Created {formatDate(portfolio.created_at.slice(0, 10))} ·{" "}
            {portfolio.simulation_available
              ? `${portfolio.holdings.length} holdings`
              : "Latest simulation unavailable"}
          </p>
        </div>
        <Link
          className="button button-primary"
          to={`/sessions/new?portfolio=${portfolio.id}`}
        >
          New simulation
        </Link>
      </section>
      {!portfolio.simulation_available && (
        <ErrorMessage message="This portfolio's latest simulation uses a different historical dataset. Its saved balances are unavailable, but you can start a new simulation with the current dataset." />
      )}
      {error && <ErrorMessage message={error} />}
      <section className="metric-grid metric-grid-five">
        <MetricCard label="Equity" value={formatCurrency(portfolio.equity)} />
        <MetricCard label="Available cash" value={formatCurrency(portfolio.cash)} />
        <MetricCard label="Market value" value={formatCurrency(portfolio.market_value)} />
        <MetricCard label="Realized P&L" value={formatCurrency(portfolio.realized_pnl)} />
        <MetricCard label="Unrealized P&L" value={formatCurrency(portfolio.unrealized_pnl)} />
      </section>
      <div className="content-grid">
        <LineChart title="Portfolio equity" data={equityHistory} />
        <LineChart
          title="Daily return"
          data={returnHistory}
          kind="percent"
          tone="blue"
        />
      </div>
      <section className="panel data-panel">
        <div className="panel-heading">
          <div>
            <p className="eyebrow">POSITIONS</p>
            <h2>Holdings</h2>
          </div>
        </div>
        {portfolio.holdings.length === 0 ? (
          <p className="muted">No positions yet. Holdings appear after trades execute.</p>
        ) : (
          <div className="table-wrap">
            <table>
              <thead>
                <tr><th>Instrument</th><th>Quantity</th><th>Average cost</th></tr>
              </thead>
              <tbody>
                {portfolio.holdings.map((position) => (
                  <tr key={position.instrument_key}>
                    <td>{instrumentSymbol(portfolio.instruments, position.instrument_key)}</td>
                    <td>{position.quantity.toLocaleString()}</td>
                    <td>{formatCurrency(position.average_cost)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
      <section className="panel data-panel">
        <div className="panel-heading">
          <div>
            <p className="eyebrow">RESULTS</p>
            <h2>Performance summary</h2>
          </div>
        </div>
        {performance?.metrics ? (
          <div className="metric-grid metric-grid-four compact-metrics">
            <MetricCard label="Total return" value={formatPercent(performance.metrics.total_return)} />
            <MetricCard label="Maximum drawdown" value={formatPercent(performance.metrics.maximum_drawdown)} />
            <MetricCard label="Benchmark return" value={formatPercent(performance.metrics.benchmark_return)} />
            <MetricCard label="Completed sessions" value={String(performance.metrics.completed_sessions)} />
          </div>
        ) : (
          <p className="muted">No completed simulation metrics are available.</p>
        )}
      </section>
      <section className="content-grid portfolio-bottom">
        <div className="panel data-panel">
          <div className="panel-heading">
            <div><p className="eyebrow">HISTORY</p><h2>Simulations</h2></div>
          </div>
          {sessions.length === 0 ? (
            <EmptyState title="No simulation history" description="Create a simulation to begin tracking portfolio performance." />
          ) : (
            <div className="session-list">
              {sessions.map((session) => {
                const instruments = session.instruments ?? [];
                const config = session.config;
                const simulationAvailable =
                  session.simulation_available && config !== null;
                const content = (
                  <>
                    <span className={`status-dot status-${session.status}`} />
                    <span className="session-row-main">
                      <strong>
                        {!simulationAvailable
                          ? "Saved simulation"
                          : instruments.length
                          ? instruments
                              .slice(0, 3)
                              .map((instrument) => instrument.symbol)
                              .join(", ")
                          : `${config?.instrument_keys.length ?? 0} stocks`}
                      </strong>
                      <span>
                        {simulationAvailable && config
                          ? `${formatDate(session.current_date)} · ${session.status}`
                          : "Historical data changed; this simulation is unavailable."}
                      </span>
                    </span>
                    {simulationAvailable ? (
                      <span className="row-arrow">→</span>
                    ) : (
                      <span className="status-pill">Unavailable</span>
                    )}
                  </>
                );
                return simulationAvailable ? (
                  <Link className="session-row" to={`/sessions/${session.id}`} key={session.id}>
                    {content}
                  </Link>
                ) : (
                  <div className="session-row" key={session.id}>
                    {content}
                  </div>
                );
              })}
            </div>
          )}
        </div>
        <form className="panel form-stack" onSubmit={handleRename}>
          <div><p className="eyebrow">SETTINGS</p><h2>Portfolio details</h2></div>
          <label htmlFor="portfolio-name">
            Portfolio name
            <input id="portfolio-name" maxLength={120} required value={name} onChange={(event) => setName(event.target.value)} />
          </label>
          <p className="field-hint">
            Starting capital is {formatCurrency(portfolio.starting_cash)}. It can only be changed before a simulation is created.
          </p>
          <button className="button button-secondary" disabled={saving || name.trim() === portfolio.name}>
            {saving ? "Saving…" : "Save name"}
          </button>
        </form>
      </section>
    </>
  );
}
