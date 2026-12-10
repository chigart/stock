import { NavLink, Outlet, Route, Routes } from "react-router-dom";
import { useDashboard } from "./dashboard-context";
import { IngestionPage } from "./pages/IngestionPage";
import { MarketDataPage } from "./pages/MarketDataPage";
import { OverviewPage } from "./pages/OverviewPage";
import { PipelinePage } from "./pages/PipelinePage";

function Layout() {
  const { overview, stale, error, lastUpdated, loading, refresh } = useDashboard();
  const marketClock = overview?.integrations.market_clock;
  const clockData = marketClock?.data as
    | { is_open?: boolean; next_open?: string | null; next_close?: string | null }
    | undefined;
  const marketState =
    marketClock?.status !== "available"
      ? "unavailable"
      : clockData?.is_open
        ? "open"
        : "closed";

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand">
          <span className="brand-mark">MD</span>
          <span>
            <strong>Market Data</strong>
            <small>Engineering operations</small>
          </span>
        </div>
        <div className={`market-clock market-${marketState}`} aria-live="polite">
          <span className="status-dot" />
          <span>
            Market {marketState === "unavailable" ? "status unavailable" : marketState}
          </span>
          {marketState === "open" && clockData?.next_close && (
            <small>Closes {new Date(clockData.next_close).toLocaleTimeString()}</small>
          )}
          {marketState === "closed" && clockData?.next_open && (
            <small>Opens {new Date(clockData.next_open).toLocaleString()}</small>
          )}
        </div>
        <button className="button button-quiet" onClick={() => void refresh()} disabled={loading}>
          {loading ? "Refreshing..." : "Refresh"}
        </button>
      </header>
      <div className="workspace">
        <aside className="sidebar">
          <p className="eyebrow">Workspace</p>
          <nav aria-label="Dashboard navigation">
            <NavLink to="/" end>Overview</NavLink>
            <NavLink to="/ingestion">Ingestion</NavLink>
            <NavLink to="/market-data">Market data</NavLink>
            <NavLink to="/pipelines">Pipeline operations</NavLink>
          </nav>
          <div className="sidebar-links">
            <a href="http://localhost:8080" target="_blank" rel="noreferrer">Airflow (open)</a>
            <a href="http://localhost:3000" target="_blank" rel="noreferrer">Grafana (open)</a>
          </div>
        </aside>
        <main className="main-content">
          {stale && (
            <div className="notice notice-warning" role="status">
              Showing stale or partial data. Last response:{" "}
              {lastUpdated?.toLocaleTimeString() ?? "none"}.
            </div>
          )}
          {error && <div className="notice notice-error">{error}</div>}
          <Outlet />
          <footer className="site-footer">
            Local observability console | Simulator data and controls are separate.
          </footer>
        </main>
      </div>
    </div>
  );
}

export function App() {
  return (
    <Routes>
      <Route element={<Layout />}>
        <Route index element={<OverviewPage />} />
        <Route path="ingestion" element={<IngestionPage />} />
        <Route path="market-data" element={<MarketDataPage />} />
        <Route path="pipelines" element={<PipelinePage />} />
        <Route path="*" element={<OverviewPage />} />
      </Route>
    </Routes>
  );
}
