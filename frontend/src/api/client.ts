import type {
  DailyBar,
  DatasetInspectionResponse,
  Execution,
  Order,
  OrderCreateRequest,
  Page,
  Portfolio,
  PortfolioPerformance,
  QuickStartOptions,
  QuickStartRequest,
  SessionCreateRequest,
  SimulationListItem,
  SimulationSession,
  TokenResponse,
  User,
} from "./types";

export const TOKEN_KEY = "market-replay-access-token";

const API_BASE_URL = (
  import.meta.env.VITE_API_BASE_URL ?? ""
).replace(/\/+$/, "");

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly code: string,
  ) {
    super(message);
    this.name = "ApiError";
  }
}

export async function request<T>(
  path: string,
  options: RequestInit = {},
  token?: string | null,
): Promise<T> {
  const headers = new Headers(options.headers);
  if (options.body !== undefined) headers.set("Content-Type", "application/json");
  if (token) headers.set("Authorization", `Bearer ${token}`);

  let response: Response;
  try {
    response = await fetch(`${API_BASE_URL}${path}`, { ...options, headers });
  } catch (error) {
    const message = error instanceof Error ? error.message : "Network request failed";
    throw new ApiError(`Could not connect to the API: ${message}`, 0, "network_error");
  }

  if (response.status === 401 && token) {
    window.dispatchEvent(new Event("market-replay:unauthorized"));
  }
  if (response.status === 204) return undefined as T;

  let body: unknown;
  try {
    body = await response.json();
  } catch {
    throw new ApiError(
      "The API returned an invalid response.",
      response.status,
      "invalid_response",
    );
  }
  if (!response.ok) {
    const errorBody = body as {
      error?: { code?: string; message?: string };
    };
    throw new ApiError(
      errorBody.error?.message ?? `Request failed with status ${response.status}`,
      response.status,
      errorBody.error?.code ?? "request_error",
    );
  }
  return body as T;
}

function query(values: Record<string, string | number | undefined>): string {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(values)) {
    if (value !== undefined) params.set(key, String(value));
  }
  const encoded = params.toString();
  return encoded ? `?${encoded}` : "";
}

export const api = {
  register(email: string, password: string): Promise<User> {
    return request("/api/v1/auth/register", {
      method: "POST",
      body: JSON.stringify({ email, password }),
    });
  },
  login(email: string, password: string): Promise<TokenResponse> {
    return request("/api/v1/auth/login", {
      method: "POST",
      body: JSON.stringify({ email, password }),
    });
  },
  me(token: string): Promise<User> {
    return request("/api/v1/auth/me", {}, token);
  },
  logout(token: string): Promise<void> {
    return request("/api/v1/auth/logout", { method: "POST" }, token);
  },
  portfolios(token: string): Promise<Portfolio[]> {
    return request("/api/v1/portfolios", {}, token);
  },
  portfolio(id: string, token: string): Promise<Portfolio> {
    return request(`/api/v1/portfolios/${id}`, {}, token);
  },
  createPortfolio(
    name: string,
    starting_cash: string,
    token: string,
  ): Promise<Portfolio> {
    return request(
      "/api/v1/portfolios",
      { method: "POST", body: JSON.stringify({ name, starting_cash }) },
      token,
    );
  },
  updatePortfolio(
    id: string,
    body: { name?: string; starting_cash?: string },
    token: string,
  ): Promise<Portfolio> {
    return request(
      `/api/v1/portfolios/${id}`,
      { method: "PATCH", body: JSON.stringify(body) },
      token,
    );
  },
  sessions(token: string): Promise<Page<SimulationListItem>> {
    return request("/api/v1/sessions?limit=8", {}, token);
  },
  session(id: string, token: string): Promise<SimulationSession> {
    return request(`/api/v1/sessions/${id}`, {}, token);
  },
  createSession(body: SessionCreateRequest, token: string): Promise<SimulationSession> {
    return request(
      "/api/v1/sessions",
      { method: "POST", body: JSON.stringify(body) },
      token,
    );
  },
  quickStartOptions(token: string): Promise<QuickStartOptions> {
    return request("/api/v1/sessions/quick-start-options", {}, token);
  },
  quickStart(body: QuickStartRequest, token: string): Promise<SimulationSession> {
    return request(
      "/api/v1/sessions/quick-start",
      { method: "POST", body: JSON.stringify(body) },
      token,
    );
  },
  configureSession(
    id: string,
    body: Omit<SessionCreateRequest, "portfolio_id" | "dataset_path">,
    token: string,
  ): Promise<SimulationSession> {
    return request(
      `/api/v1/sessions/${id}/configure`,
      { method: "POST", body: JSON.stringify(body) },
      token,
    );
  },
  lifecycle(
    id: string,
    action: "start" | "pause" | "resume" | "advance" | "finish",
    token: string,
  ): Promise<{ session: SimulationSession; result: unknown | null }> {
    return request(`/api/v1/sessions/${id}/${action}`, { method: "POST" }, token);
  },
  dataset(token: string): Promise<DatasetInspectionResponse> {
    return request("/api/v1/datasets/inspect", {}, token);
  },
  marketData(
    id: string,
    instrumentKey: string,
    token: string,
    offset = 0,
  ): Promise<Page<DailyBar>> {
    return request(
      `/api/v1/sessions/${id}/market-data${query({
        instrument_key: instrumentKey,
        limit: 1000,
        offset,
      })}`,
      {},
      token,
    );
  },
  async allMarketData(
    id: string,
    instrumentKey: string,
    token: string,
  ): Promise<DailyBar[]> {
    const first = await api.marketData(id, instrumentKey, token);
    const items = [...first.items];
    const offsets = Array.from(
      {
        length: Math.max(
          0,
          Math.ceil(first.total / first.limit) - 1,
        ),
      },
      (_, index) => (index + 1) * first.limit,
    );
    for (let index = 0; index < offsets.length; index += 4) {
      const pages = await Promise.all(
        offsets
          .slice(index, index + 4)
          .map((offset) => api.marketData(id, instrumentKey, token, offset)),
      );
      items.push(...pages.flatMap((page) => page.items));
    }
    return items;
  },
  portfolioPerformance(
    id: string,
    token: string,
  ): Promise<PortfolioPerformance> {
    return request(`/api/v1/portfolios/${id}/performance?limit=100`, {}, token);
  },
  orders(id: string, token: string): Promise<Page<Order>> {
    return request(`/api/v1/sessions/${id}/orders?limit=100`, {}, token);
  },
  createOrder(
    id: string,
    body: OrderCreateRequest,
    token: string,
    idempotencyKey: string,
  ): Promise<Order> {
    return request(
      `/api/v1/sessions/${id}/orders`,
      {
        method: "POST",
        headers: { "Idempotency-Key": idempotencyKey },
        body: JSON.stringify(body),
      },
      token,
    );
  },
  cancelOrder(id: string, orderId: string, token: string): Promise<Order> {
    return request(
      `/api/v1/sessions/${id}/orders/${orderId}/cancel`,
      { method: "POST" },
      token,
    );
  },
  executions(id: string, token: string): Promise<Page<Execution>> {
    return request(`/api/v1/sessions/${id}/executions?limit=100`, {}, token);
  },
  snapshots(id: string, token: string): Promise<Page<import("./types").Snapshot>> {
    return request(`/api/v1/sessions/${id}/snapshots?limit=100`, {}, token);
  },
};
