import { useCallback, useEffect, useState, type FormEvent } from "react";
import { Link, useNavigate, useSearchParams } from "react-router-dom";
import { api } from "../api/client";
import type {
  Portfolio,
  QuickStartOptions,
  SimulationListItem,
} from "../api/types";
import { useAuth } from "../auth/AuthContext";
import { MarketScene } from "../components/MarketScene";
import { ErrorMessage, LoadingMessage } from "../components/StatusMessage";
import type { DashboardData } from "../lib/dashboardCache";
import {
  getDashboardData,
  setDashboardData,
} from "../lib/dashboardCache";
import { errorMessage, formatCurrency, formatDate } from "../lib/format";

export function DashboardPage() {
  const { token, user } = useAuth();
  const userId = user?.id;
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();
  const [initialData] = useState(() =>
    userId ? getDashboardData(userId) : null,
  );
  const [portfolios, setPortfolios] = useState<Portfolio[]>(
    initialData?.portfolios ?? [],
  );
  const [sessions, setSessions] = useState<SimulationListItem[]>(
    initialData?.sessions ?? [],
  );
  const [options, setOptions] = useState<QuickStartOptions | null>(
    initialData?.options ?? null,
  );
  const [selectedPortfolio, setSelectedPortfolio] = useState(
    searchParams.get("portfolio") ?? "",
  );
  const [loading, setLoading] = useState(initialData === null);
  const [busyPreset, setBusyPreset] = useState<string | null>(null);
  const [gameError, setGameError] = useState<string | null>(null);
  const [workspaceError, setWorkspaceError] = useState<string | null>(null);
  const [name, setName] = useState("");
  const [startingCash, setStartingCash] = useState("100000");
  const [creating, setCreating] = useState(false);

  const load = useCallback(async () => {
    if (!token) return;
    const cachedData = userId ? getDashboardData(userId) : null;
    setLoading(cachedData === null);
    setWorkspaceError(null);
    setGameError(null);
    const [workspaceResult, optionsResult] = await Promise.all([
      Promise.all([api.portfolios(token), api.sessions(token)])
        .then(([portfolioRows, sessionPage]) => ({
          portfolios: portfolioRows,
          sessions: sessionPage.items,
        }))
        .catch((reason: unknown) => ({ error: reason })),
      api
        .quickStartOptions(token)
        .then((response) => ({ options: response }))
        .catch((reason: unknown) => ({ error: reason })),
    ]);
    let updatedData: DashboardData = cachedData ?? {
      portfolios: [],
      sessions: [],
      options: null,
    };
    if ("error" in workspaceResult) {
      setWorkspaceError(errorMessage(workspaceResult.error));
    } else {
      setPortfolios(workspaceResult.portfolios);
      setSessions(workspaceResult.sessions);
      updatedData = {
        ...updatedData,
        portfolios: workspaceResult.portfolios,
        sessions: workspaceResult.sessions,
      };
    }
    if ("error" in optionsResult) {
      setGameError(errorMessage(optionsResult.error));
    } else {
      setOptions(optionsResult.options);
      updatedData = { ...updatedData, options: optionsResult.options };
    }
    if (
      userId &&
      (!("error" in workspaceResult) || !("error" in optionsResult))
    ) {
      setDashboardData(userId, updatedData);
    }
    setLoading(false);
  }, [token, userId]);

  useEffect(() => {
    void load();
  }, [load]);

  async function startGame(presetId: string) {
    if (!token) return;
    setBusyPreset(presetId);
    setGameError(null);
    try {
      const session = await api.quickStart(
        {
          preset_id: presetId,
          ...(selectedPortfolio ? { portfolio_id: selectedPortfolio } : {}),
        },
        token,
      );
      navigate(`/sessions/${session.id}`);
    } catch (reason) {
      setGameError(errorMessage(reason));
    } finally {
      setBusyPreset(null);
    }
  }

  async function handleCreatePortfolio(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!token) return;
    setCreating(true);
    setWorkspaceError(null);
    try {
      await api.createPortfolio(name.trim(), startingCash, token);
      setName("");
      await load();
    } catch (reason) {
      setWorkspaceError(errorMessage(reason));
    } finally {
      setCreating(false);
    }
  }

  if (loading) return <LoadingMessage label="Setting up your market game…" />;

  const defaultPreset = options?.presets.find(
    (preset) => preset.id === options.default_preset_id,
  );

  return (
    <>
      <section className="game-hero">
        <div className="game-hero-copy">
          <span className="game-badge">
            <span className="live-dot" /> MARKET QUEST · HISTORICAL MODE
          </span>
          <h1>
            Every great investor
            <span> starts somewhere.</span>
          </h1>
          <p>
            Pick a moment in market history, make your first trade, and see what
            happens. No finance experience or setup needed.
          </p>
          {portfolios.length > 0 && (
            <label className="game-portfolio-picker" htmlFor="game-portfolio">
              Portfolio <span>optional</span>
              <select
                id="game-portfolio"
                value={selectedPortfolio}
                onChange={(event) => setSelectedPortfolio(event.target.value)}
              >
                <option value="">Use my default portfolio</option>
                {portfolios.map((portfolio) => (
                  <option value={portfolio.id} key={portfolio.id}>
                    {portfolio.name} · {formatCurrency(portfolio.starting_cash)}
                  </option>
                ))}
              </select>
            </label>
          )}
          {portfolios.length === 0 && (
            <p className="auto-portfolio-note">
              Your starter account and $100,000 play money are created for you.
            </p>
          )}
          <button
            className="button button-primary game-play-button"
            disabled={!defaultPreset || Boolean(busyPreset)}
            onClick={() => defaultPreset && void startGame(defaultPreset.id)}
          >
            {busyPreset === defaultPreset?.id
              ? "Building your game…"
              : defaultPreset
                ? `Play ${defaultPreset.title}`
                : "Game periods unavailable"}
            <span aria-hidden="true">→</span>
          </button>
          {gameError && <ErrorMessage message={gameError} />}
          <p className="game-no-risk">Practice with historical data. No real money is used.</p>
        </div>
        <div className="game-art-wrap">
          <MarketScene />
          <div className="floating-note note-growth">
            <span>↗</span> Learn by playing
          </div>
          <div className="floating-note note-no-risk">100% pretend money</div>
        </div>
      </section>

      <section className="scenario-section" aria-labelledby="scenario-heading">
        <div className="scenario-heading">
          <div>
            <p className="eyebrow">CHOOSE YOUR CHALLENGE</p>
            <h2 id="scenario-heading">Which market story will you play?</h2>
          </div>
          <span className="scenario-hint">One click starts the simulation</span>
        </div>
        {options && options.presets.length > 0 ? (
          <div className="scenario-grid">
            {options.presets.map((preset, index) => (
              <article
                className={`scenario-card scenario-card-${index % 3}`}
                key={preset.id}
              >
                <div className="scenario-card-top">
                  <span className="scenario-icon" aria-hidden="true">
                    {index === 0 ? "✦" : index === 1 ? "↯" : "☀"}
                  </span>
                  <span className="scenario-era">
                    {formatDate(preset.start_date)} – {formatDate(preset.end_date)}
                  </span>
                </div>
                <h3>{preset.title}</h3>
                <p>{preset.description}</p>
                <div className="scenario-card-bottom">
                  <span>Up to 100 most actively traded tickers for this period</span>
                  <button
                    className="button button-secondary button-small"
                    disabled={Boolean(busyPreset)}
                    onClick={() => void startGame(preset.id)}
                  >
                    {busyPreset === preset.id ? "Starting…" : "Play this era"}
                  </button>
                </div>
              </article>
            ))}
          </div>
        ) : (
          <div className="scenario-empty">
            <p>
              No built-in market eras are available in the current historical
              dataset. Update the Gold game data to play.
            </p>
          </div>
        )}
      </section>

      <section className="beginner-tip-row" aria-label="Beginner tips">
        <article>
          <span className="tip-number">01</span>
          <div><strong>Choose a stock</strong><p>Each symbol is a real company from that era.</p></div>
        </article>
        <article>
          <span className="tip-number">02</span>
          <div><strong>Buy or sell</strong><p>Use play money. You can’t lose real cash.</p></div>
        </article>
        <article>
          <span className="tip-number">03</span>
          <div><strong>Advance the day</strong><p>Your order fills at the next market opening price.</p></div>
        </article>
      </section>

      <details className="secondary-lobby">
        <summary>Your saved games and portfolios</summary>
        {workspaceError && <ErrorMessage message={workspaceError} />}
        <div className="saved-workspace-grid">
          <section>
            <div className="section-heading">
              <div><p className="eyebrow">CONTINUE PLAYING</p><h2>Recent games</h2></div>
            </div>
            {sessions.length === 0 ? (
              <p className="muted">Your games will appear here after you start one.</p>
            ) : (
              <div className="session-list">
                {sessions.map((session) => {
                  const instruments = session.instruments ?? [];
                  const symbols = instruments
                    .slice(0, 3)
                    .map((instrument) => instrument.symbol);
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
                            : symbols.length
                              ? `${symbols.join(", ")}${instruments.length > 3 ? "…" : ""}`
                              : `${config?.instrument_keys.length ?? 0} stocks`}
                        </strong>
                        <span>
                          {simulationAvailable && config
                            ? `${formatDate(session.current_date)} · ${formatDate(config.start_date)} to ${formatDate(config.end_date)}`
                            : "Historical data changed; this simulation is unavailable."}
                        </span>
                      </span>
                      <span className="status-pill">
                        {simulationAvailable ? session.status : "Unavailable"}
                      </span>
                    </>
                  );
                  return simulationAvailable ? (
                    <Link
                      className="session-row"
                      to={`/sessions/${session.id}`}
                      key={session.id}
                    >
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
          </section>
          <section>
            <div className="section-heading">
              <div><p className="eyebrow">YOUR ACCOUNTS</p><h2>Portfolios</h2></div>
            </div>
            {portfolios.length > 0 && (
              <div className="saved-portfolios">
                {portfolios.map((portfolio) => (
                  <Link
                    className="saved-portfolio"
                    key={portfolio.id}
                    to={`/portfolios/${portfolio.id}`}
                  >
                      <span>
                        <strong>{portfolio.name}</strong>
                        <small>
                          {portfolio.simulation_available
                            ? "Portfolio"
                            : "Latest simulation unavailable"}
                        </small>
                      </span>
                      <strong>
                        {formatCurrency(portfolio.equity)}
                        {portfolio.simulation_available ? " →" : ""}
                      </strong>
                  </Link>
                ))}
              </div>
            )}
            <form className="inline-create panel" onSubmit={handleCreatePortfolio}>
              <h3>Create portfolio</h3>
              <label htmlFor="portfolio-create-name">
                Name
                <input
                  id="portfolio-create-name"
                  maxLength={120}
                  required
                  value={name}
                  onChange={(event) => setName(event.target.value)}
                />
              </label>
              <label htmlFor="portfolio-starting-capital">
                Starting capital
                <input
                  id="portfolio-starting-capital"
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
          </section>
        </div>
      </details>
    </>
  );
}
