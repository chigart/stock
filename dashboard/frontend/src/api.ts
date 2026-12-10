export type IntegrationStatus = {
  status: "available" | "unavailable" | "not_configured";
  data?: unknown;
  error?: string;
  up?: unknown;
};

export type DashboardOverview = {
  generated_at: string;
  integrations: Record<string, IntegrationStatus>;
  targets: Record<string, unknown>;
  resources: Record<string, IntegrationStatus>;
  market_summary: IntegrationStatus;
};

export type MarketEvent = {
  event_time: string;
  symbol: string;
  event_type: "trade" | "quote" | "bar";
  price: string | null;
  quantity: string | null;
  bid_price: string | null;
  ask_price: string | null;
  bid_size: string | null;
  ask_size: string | null;
  open: string | null;
  high: string | null;
  low: string | null;
  close: string | null;
  volume: string | null;
};

export type DagRun = {
  dag_run_id?: string;
  run_id?: string;
  state?: string;
  logical_date?: string;
  start_date?: string | null;
  end_date?: string | null;
  conf?: Record<string, unknown>;
};

export async function requestJson<T>(
  path: string,
  options?: RequestInit,
): Promise<T> {
  const response = await fetch(`/api/v1${path}`, {
    ...options,
    headers: {
      Accept: "application/json",
      ...(options?.body ? { "Content-Type": "application/json" } : {}),
      ...options?.headers,
    },
  });
  const body: unknown = await response.json().catch(() => undefined);
  if (!response.ok) {
    const root = body as { detail?: { message?: string }; error?: { message?: string } } | undefined;
    throw new Error(
      root?.detail?.message || root?.error?.message || `Request failed (${response.status})`,
    );
  }
  return body as T;
}

export const dashboardApi = {
  overview: () => requestJson<DashboardOverview>("/overview"),
  ingestion: () => requestJson<Record<string, unknown>>("/ingestion/status"),
  events: (params: URLSearchParams) =>
    requestJson<{ events: MarketEvent[]; count: number }>(`/market/events?${params}`),
  runs: (dagId: string) =>
    requestJson<{ runs: DagRun[] }>(`/airflow/dags/${dagId}/runs?limit=20`),
  tasks: (dagId: string, runId: string) =>
    requestJson<{ tasks: Record<string, unknown>[] }>(
      `/airflow/dags/${dagId}/runs/${encodeURIComponent(runId)}/tasks`,
    ),
  trigger: (dagId: string, body: Record<string, unknown>) =>
    requestJson<Record<string, unknown>>(`/airflow/dags/${dagId}/runs`, {
      method: "POST",
      body: JSON.stringify(body),
    }),
  startStreaming: (body: Record<string, unknown>) =>
    requestJson<Record<string, unknown>>("/operations/streaming/start", {
      method: "POST",
      body: JSON.stringify(body),
    }),
  stopStreaming: (runId: string) =>
    requestJson<Record<string, unknown>>(
      `/operations/streaming/${encodeURIComponent(runId)}/stop`,
      { method: "POST" },
    ),
};
