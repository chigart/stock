import { useEffect, useMemo, useState, type FormEvent } from "react";
import { Link, useNavigate, useSearchParams } from "react-router-dom";
import { api } from "../api/client";
import type { DatasetInspection, Portfolio } from "../api/types";
import { useAuth } from "../auth/AuthContext";
import { ErrorMessage, LoadingMessage } from "../components/StatusMessage";
import { errorMessage, formatCurrency } from "../lib/format";

export function NewSessionPage() {
  const { token } = useAuth();
  const navigate = useNavigate();
  const [params] = useSearchParams();
  const [portfolios, setPortfolios] = useState<Portfolio[]>([]);
  const [inspection, setInspection] = useState<DatasetInspection | null>(null);
  const [portfolioId, setPortfolioId] = useState(params.get("portfolio") ?? "");
  const [search, setSearch] = useState("");
  const [selected, setSelected] = useState<string[]>([]);
  const [startDate, setStartDate] = useState("");
  const [endDate, setEndDate] = useState("");
  const [fee, setFee] = useState("0");
  const [slippage, setSlippage] = useState("0");
  const [maxQuantity, setMaxQuantity] = useState("");
  const [benchmark, setBenchmark] = useState("");
  const [loading, setLoading] = useState(true);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!token) return;
    let active = true;
    Promise.all([api.portfolios(token), api.dataset(token)])
      .then(([portfolioRows, datasetResponse]) => {
        if (!active) return;
        setPortfolios(portfolioRows);
        setInspection(datasetResponse.inspection);
        setPortfolioId((current) => current || portfolioRows[0]?.id || "");
        setStartDate(datasetResponse.inspection.first_session);
        setEndDate(datasetResponse.inspection.last_session);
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
  }, [token]);

  const visibleInstruments = useMemo(() => {
    const needle = search.trim().toLowerCase();
    return (inspection?.instruments ?? []).filter(({ instrument }) =>
      `${instrument.symbol} ${instrument.instrument_key} ${instrument.category}`
        .toLowerCase()
        .includes(needle),
    );
  }, [inspection, search]);

  function toggleInstrument(instrumentKey: string) {
    setSelected((current) => {
      if (current.includes(instrumentKey)) {
        return current.filter((key) => key !== instrumentKey);
      }
      if (current.length >= 20) {
        setError("A simulation can include at most 20 instruments.");
        return current;
      }
      setError(null);
      return [...current, instrumentKey];
    });
  }

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!token || !inspection) return;
    if (selected.length === 0) {
      setError("Select at least one instrument.");
      return;
    }
    setError(null);
    setSubmitting(true);
    try {
      const session = await api.createSession(
        {
          portfolio_id: portfolioId,
          dataset_path: inspection.dataset_path,
          start_date: startDate,
          end_date: endDate,
          instrument_keys: selected,
          transaction_fee: fee,
          slippage_bps: slippage,
          maximum_order_quantity: maxQuantity ? Number(maxQuantity) : null,
          benchmark_instrument_key: benchmark || null,
        },
        token,
      );
      navigate(`/sessions/${session.id}`);
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setSubmitting(false);
    }
  }

  if (loading) return <LoadingMessage label="Inspecting local historical data…" />;
  if (!inspection) {
    return (
      <>
        <Link className="back-link" to="/">← Overview</Link>
        {error && <ErrorMessage message={error} />}
        <section className="panel data-panel">
          <h1>Historical dataset unavailable</h1>
          <p className="muted">
            Generate or configure a Gold `game_daily_bars` dataset, then try again.
          </p>
        </section>
      </>
    );
  }

  if (portfolios.length === 0) {
    return (
      <>
        <Link className="back-link" to="/">← Overview</Link>
        <section className="panel data-panel">
          <h1>Create a portfolio first</h1>
          <p className="muted">A simulation uses the starting capital of one portfolio.</p>
          <Link className="button button-primary" to="/">Go to overview</Link>
        </section>
      </>
    );
  }

  return (
    <>
      <section className="page-heading">
        <div>
          <Link className="back-link" to="/">← Overview</Link>
          <p className="eyebrow">NEW REPLAY</p>
          <h1>Configure simulation</h1>
          <p className="page-subtitle">
            Select a versioned local dataset, trading period, and instrument universe.
          </p>
        </div>
      </section>
      {error && <ErrorMessage message={error} />}
      <form className="session-setup-grid" onSubmit={handleSubmit}>
        <section className="panel form-stack">
          <div className="panel-heading">
            <div><p className="eyebrow">ACCOUNT & PERIOD</p><h2>Simulation setup</h2></div>
          </div>
          <label>
            Portfolio
            <select
              value={portfolioId}
              onChange={(event) => setPortfolioId(event.target.value)}
              required
            >
              {portfolios.map((portfolio) => (
                <option value={portfolio.id} key={portfolio.id}>
                  {portfolio.name} · {formatCurrency(portfolio.starting_cash)} starting cash
                </option>
              ))}
            </select>
          </label>
          <div className="field-pair">
            <label>
              Start date
              <input
                type="date"
                min={inspection.first_session}
                max={inspection.last_session}
                required
                value={startDate}
                onChange={(event) => setStartDate(event.target.value)}
              />
            </label>
            <label>
              End date
              <input
                type="date"
                min={startDate || inspection.first_session}
                max={inspection.last_session}
                required
                value={endDate}
                onChange={(event) => setEndDate(event.target.value)}
              />
            </label>
          </div>
          <div className="field-pair">
            <label>
              Transaction fee
              <input
                type="number"
                min="0"
                step="any"
                required
                value={fee}
                onChange={(event) => setFee(event.target.value)}
              />
            </label>
            <label>
              Slippage (basis points)
              <input
                type="number"
                min="0"
                max="9999.999999"
                step="any"
                required
                value={slippage}
                onChange={(event) => setSlippage(event.target.value)}
              />
            </label>
          </div>
          <div className="field-pair">
            <label>
              Max order quantity
              <input
                type="number"
                min="1"
                max="1000000000"
                step="1"
                placeholder="No additional limit"
                value={maxQuantity}
                onChange={(event) => setMaxQuantity(event.target.value)}
              />
            </label>
            <label>
              Benchmark (optional)
              <select value={benchmark} onChange={(event) => setBenchmark(event.target.value)}>
                <option value="">No benchmark</option>
                {inspection.instruments.map(({ instrument }) => (
                  <option value={instrument.instrument_key} key={instrument.instrument_key}>
                    {instrument.symbol} · {instrument.category}
                  </option>
                ))}
              </select>
            </label>
          </div>
          <div className="dataset-note">
            <span>PINNED GOLD DATASET</span>
            <strong>{inspection.dataset_path}</strong>
            <small>
              {inspection.rows.toLocaleString()} daily bars ·{" "}
              {inspection.session_count.toLocaleString()} market sessions
            </small>
          </div>
        </section>
        <section className="panel instrument-panel">
          <div className="panel-heading">
            <div>
              <p className="eyebrow">UNIVERSE</p>
              <h2>Select instruments</h2>
            </div>
            <span className="selection-count">{selected.length} / 20</span>
          </div>
          <label>
            Search by symbol or category
            <input
              type="search"
              placeholder="Search instruments…"
              value={search}
              onChange={(event) => setSearch(event.target.value)}
            />
          </label>
          <div className="instrument-list">
            {visibleInstruments.map(({ instrument, first_date, last_date }) => (
              <label className="instrument-option" key={instrument.instrument_key}>
                <input
                  type="checkbox"
                  checked={selected.includes(instrument.instrument_key)}
                  onChange={() => toggleInstrument(instrument.instrument_key)}
                />
                <span className="instrument-symbol">{instrument.symbol}</span>
                <span className="instrument-meta">
                  {instrument.category} · {first_date} to {last_date}
                </span>
              </label>
            ))}
            {visibleInstruments.length === 0 && (
              <p className="muted">No instruments match this search.</p>
            )}
          </div>
          <button
            className="button button-primary button-wide"
            disabled={submitting || !portfolioId || selected.length === 0}
          >
            {submitting ? "Creating simulation…" : "Create simulation"}
          </button>
        </section>
      </form>
    </>
  );
}
