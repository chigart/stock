import { useCallback, useEffect, useState, type FormEvent } from "react";
import { Link } from "react-router-dom";
import { api } from "../api/client";
import type { Portfolio, SimulationSession } from "../api/types";
import { useAuth } from "../auth/AuthContext";
import { EmptyState, ErrorMessage, LoadingMessage } from "../components/StatusMessage";
import { MetricCard } from "../components/MetricCard";
import { errorMessage, formatCurrency, formatDate } from "../lib/format";

export function DashboardPage() {
  const { token } = useAuth();
  const [portfolios, setPortfolios] = useState<Portfolio[]>([]);
  const [sessions, setSessions] = useState<SimulationSession[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [name, setName] = useState("");
  const [startingCash, setStartingCash] = useState("100000");
  const [creating, setCreating] = useState(false);

  const load = useCallback(async () => {
    if (!token) return;
    setLoading(true);
    setError(null);
    try {
      const [portfolioRows, sessionPage] = await Promise.all([
        api.portfolios(token),
        api.sessions(token),
      ]);
      setPortfolios(portfolioRows);
      setSessions(sessionPage.items);
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setLoading(false);
    }
  }, [token]);

  useEffect(() => {
    void load();
  }, [load]);

  async function handleCreatePortfolio(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!token) return;
    setCreating(true);
    setError(null);
    try {
      await api.createPortfolio(name.trim(), startingCash, token);
      setName("");
      await load();
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setCreating(false);
    }
  }

  if (loading) return <LoadingMessage label="Loading your workspace…" />;

  return (
    <>
      <section className="page-heading">
        <div>
          <p className="eyebrow">YOUR WORKSPACE</p>
          <h1>Overview</h1>
          <p className="page-subtitle">
            Manage portfolios and continue a historical simulation.
          </p>
        </div>
        <Link className="button button-primary" to="/sessions/new">
          Create simulation
        </Link>
      </section>
      {error && <ErrorMessage message={error} />}
      <section className="metric-grid">
        <MetricCard label="Portfolios" value={String(portfolios.length)} />
        <MetricCard label="Simulations" value={String(sessions.length)} />
        <MetricCard
          label="Combined equity"
          value={formatCurrency(
            portfolios.reduce((total, portfolio) => total + Number(portfolio.equity), 0),
          )}
          detail="Latest backend valuations"
        />
      </section>
      <section className="content-grid dashboard-grid">
        <div className="section-block">
          <div className="section-heading">
            <div>
              <p className="eyebrow">ACCOUNTS</p>
              <h2>Your portfolios</h2>
            </div>
          </div>
          {portfolios.length === 0 ? (
            <EmptyState
              title="Start with a portfolio"
              description="Choose a name and starting balance to create your first simulation account."
            />
          ) : (
            <div className="portfolio-grid">
              {portfolios.map((portfolio) => (
                <Link
                  className="portfolio-card"
                  key={portfolio.id}
                  to={`/portfolios/${portfolio.id}`}
                >
                  <span className="card-kicker">PORTFOLIO</span>
                  <strong>{portfolio.name}</strong>
                  <span className="portfolio-equity">{formatCurrency(portfolio.equity)}</span>
                  <span className="card-foot">
                    {portfolio.holdings.length} open position
                    {portfolio.holdings.length === 1 ? "" : "s"}
                    <span aria-hidden="true">→</span>
                  </span>
                </Link>
              ))}
            </div>
          )}
          <form className="inline-create panel" onSubmit={handleCreatePortfolio}>
            <h3>Create portfolio</h3>
            <label>
              Name
              <input
                maxLength={120}
                required
                value={name}
                onChange={(event) => setName(event.target.value)}
              />
            </label>
            <label>
              Starting capital
              <input
                type="number"
                min="0.01"
                step="0.01"
                required
                value={startingCash}
                onChange={(event) => setStartingCash(event.target.value)}
              />
            </label>
            <button className="button button-secondary" disabled={creating}>
              {creating ? "Creating…" : "Add portfolio"}
            </button>
          </form>
        </div>
        <div className="section-block">
          <div className="section-heading">
            <div>
              <p className="eyebrow">RECENT ACTIVITY</p>
              <h2>Simulation history</h2>
            </div>
          </div>
          {sessions.length === 0 ? (
            <EmptyState
              title="No simulations yet"
              description="Create a simulation to replay historical market sessions."
              action={
                <Link className="button button-secondary" to="/sessions/new">
                  Set up a simulation
                </Link>
              }
            />
          ) : (
            <div className="session-list">
              {sessions.map((session) => (
                <Link
                  className="session-row"
                  to={`/sessions/${session.id}`}
                  key={session.id}
                >
                  <span className={`status-dot status-${session.status}`} />
                  <span className="session-row-main">
                    <strong>
                      {session.config.instrument_keys.slice(0, 3).join(", ")}
                      {session.config.instrument_keys.length > 3 ? "…" : ""}
                    </strong>
                    <span>
                      {formatDate(session.current_date)} · {session.config.start_date} to{" "}
                      {session.config.end_date}
                    </span>
                  </span>
                  <span className={`status-pill status-${session.status}`}>
                    {session.status}
                  </span>
                </Link>
              ))}
            </div>
          )}
        </div>
      </section>
    </>
  );
}
