import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from "react";
import {
  dashboardApi,
  type DashboardOverview,
  type DagRun,
  type MarketEvent,
} from "./api";

type DashboardState = {
  overview: DashboardOverview | null;
  ingestion: Record<string, unknown> | null;
  events: MarketEvent[];
  runs: DagRun[];
  loading: boolean;
  stale: boolean;
  error: string | null;
  lastUpdated: Date | null;
  refresh: () => Promise<void>;
  refreshRuns: () => Promise<void>;
  refreshEvents: (params?: URLSearchParams) => Promise<void>;
};

const DashboardContext = createContext<DashboardState | null>(null);

export function DashboardProvider({ children }: { children: ReactNode }) {
  const [overview, setOverview] = useState<DashboardOverview | null>(null);
  const [ingestion, setIngestion] = useState<Record<string, unknown> | null>(null);
  const [events, setEvents] = useState<MarketEvent[]>([]);
  const [runs, setRuns] = useState<DagRun[]>([]);
  const [loading, setLoading] = useState(true);
  const [stale, setStale] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [lastUpdated, setLastUpdated] = useState<Date | null>(null);
  const requestInFlight = useRef(false);
  const hasLoaded = useRef(false);

  const refreshRuns = useCallback(async () => {
    const response = await dashboardApi.runs("market_streaming_pipeline");
    setRuns(response.runs);
  }, []);

  const refreshEvents = useCallback(async (params = new URLSearchParams()) => {
    if (!params.has("since_minutes")) params.set("since_minutes", "60");
    if (!params.has("limit")) params.set("limit", "50");
    const response = await dashboardApi.events(params);
    setEvents(response.events);
  }, []);

  const refresh = useCallback(async () => {
    if (requestInFlight.current) return;
    requestInFlight.current = true;
    setLoading(!hasLoaded.current);
    const results = await Promise.allSettled([
      dashboardApi.overview(),
      dashboardApi.ingestion(),
      refreshEvents(),
      refreshRuns(),
    ]);
    const errors: string[] = [];
    if (results[0].status === "fulfilled") setOverview(results[0].value);
    else errors.push(`Overview: ${errorMessage(results[0].reason)}`);
    if (results[1].status === "fulfilled") setIngestion(results[1].value);
    else errors.push(`Ingestion: ${errorMessage(results[1].reason)}`);
    if (results[2].status === "rejected") {
      errors.push(`Market data: ${errorMessage(results[2].reason)}`);
    }
    if (results[3].status === "rejected") {
      errors.push(`Airflow: ${errorMessage(results[3].reason)}`);
    }
    setError(errors.length ? errors.join(" | ") : null);
    setStale(errors.length > 0);
    if (results.some((result) => result.status === "fulfilled")) {
      setLastUpdated(new Date());
    }
    setLoading(false);
    hasLoaded.current = true;
    requestInFlight.current = false;
  }, [refreshEvents, refreshRuns]);

  useEffect(() => {
    void refresh();
    const interval = window.setInterval(() => void refresh(), 30_000);
    return () => window.clearInterval(interval);
  }, [refresh]);

  const value = useMemo(
    () => ({
      overview,
      ingestion,
      events,
      runs,
      loading,
      stale,
      error,
      lastUpdated,
      refresh,
      refreshRuns,
      refreshEvents,
    }),
    [
      overview,
      ingestion,
      events,
      runs,
      loading,
      stale,
      error,
      lastUpdated,
      refresh,
      refreshRuns,
      refreshEvents,
    ],
  );
  return <DashboardContext.Provider value={value}>{children}</DashboardContext.Provider>;
}

export function useDashboard(): DashboardState {
  const context = useContext(DashboardContext);
  if (!context) throw new Error("useDashboard must be used within DashboardProvider");
  return context;
}

function errorMessage(reason: unknown): string {
  return reason instanceof Error ? reason.message : "unavailable";
}
