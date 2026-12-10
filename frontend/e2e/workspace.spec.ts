import { expect, test, type Route } from "@playwright/test";
import type {
  DailyBar,
  Execution,
  Order,
  Portfolio,
  SimulationSession,
  Snapshot,
} from "../src/api/types";

const user = {
  id: "user-1",
  email: "trader@example.test",
  created_at: "2025-01-01T00:00:00Z",
};
const bars: DailyBar[] = [
  {
    trade_date: "2025-01-02",
    instrument_key: "key-a",
    open: "10",
    high: "11",
    low: "9",
    close: "10.5",
    volume: "1000",
  },
  {
    trade_date: "2025-01-03",
    instrument_key: "key-a",
    open: "11",
    high: "12",
    low: "10",
    close: "11.5",
    volume: "1200",
  },
];

test("completes a local simulation workflow and recovers it after refresh", async ({
  page,
}) => {
  let portfolio: Portfolio | null = null;
  let session: SimulationSession | null = null;
  const orders: Order[] = [];
  const executions: Execution[] = [];
  const snapshots: Snapshot[] = [];

  await page.route("**/api/v1/**", async (route) => {
    await respondToApi(route, {
      portfolio: () => portfolio,
      setPortfolio: (value) => {
        portfolio = value;
      },
      session: () => session,
      setSession: (value) => {
        session = value;
      },
      orders,
      executions,
      snapshots,
    });
  });

  await page.goto("/register");
  await page.getByLabel("Email").fill(user.email);
  await page.getByLabel("Password").fill("a-long-test-password");
  await page.getByRole("button", { name: "Create account" }).click();
  await expect(page).toHaveURL(/\/login\?registered=1$/);
  await page.getByLabel("Email").fill(user.email);
  await page.getByLabel("Password").fill("a-long-test-password");
  await page.getByRole("button", { name: "Sign in" }).click();
  await expect(page.getByRole("heading", { name: "Overview" })).toBeVisible();

  await page.getByLabel("Name").fill("Replay portfolio");
  await page.getByLabel("Starting capital").fill("50000");
  await page.getByRole("button", { name: "Add portfolio" }).click();
  await expect(page.getByRole("link", { name: /Replay portfolio/ })).toBeVisible();

  await page.getByRole("link", { name: "Create simulation" }).click();
  await expect(page.getByRole("heading", { name: "Configure simulation" })).toBeVisible();
  await page.getByRole("checkbox").check();
  await page.getByRole("button", { name: "Create simulation" }).click();
  await expect(page.getByRole("heading", { name: "key-a", exact: true })).toBeVisible();

  await page.getByRole("button", { name: "Start" }).click();
  await page.getByRole("button", { name: "Advance one day" }).click();
  await expect(page.getByText("As of Jan 2, 2025")).toBeVisible();
  await expect(page.getByText("1 observed sessions").first()).toBeVisible();

  await page.getByLabel("Quantity").fill("2");
  await page.getByRole("button", { name: "Submit order" }).click();
  await expect(page.getByRole("status")).toContainText("submitted");
  await page.getByRole("button", { name: "Advance one day" }).click();
  await expect(page.getByText("finished", { exact: true }).first()).toBeVisible();
  await expect(page.getByText("filled", { exact: true }).first()).toBeVisible();
  await expect(page.getByRole("heading", { name: "Executions" })).toBeVisible();
  await expect(page.getByText("ORD-00000001").first()).toBeVisible();

  await page.getByRole("link", { name: "← Portfolio" }).click();
  await expect(page.getByRole("heading", { name: "Replay portfolio" })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Performance summary" })).toBeVisible();
  await expect(page.getByText("Total return")).toBeVisible();

  await page.getByRole("link", { name: /key-a/ }).click();
  await page.reload();
  await expect(page.getByRole("heading", { name: "key-a", exact: true })).toBeVisible();
  await expect(page.getByText("As of Jan 3, 2025")).toBeVisible();
  await expect(page.getByText("finished", { exact: true }).first()).toBeVisible();
});

interface ApiState {
  portfolio: () => Portfolio | null;
  setPortfolio: (value: Portfolio) => void;
  session: () => SimulationSession | null;
  setSession: (value: SimulationSession) => void;
  orders: Order[];
  executions: Execution[];
  snapshots: Snapshot[];
}

async function respondToApi(route: Route, state: ApiState): Promise<void> {
  const request = route.request();
  const { pathname, searchParams } = new URL(request.url());
  const method = request.method();
  let status = 200;
  let body: unknown = {};
  const portfolio = state.portfolio();
  const session = state.session();

  if (pathname.endsWith("/auth/register") && method === "POST") {
    status = 201;
    body = user;
  } else if (pathname.endsWith("/auth/login") && method === "POST") {
    body = { access_token: "mock-token", token_type: "bearer", expires_at: "2025-02-01T00:00:00Z" };
  } else if (pathname.endsWith("/auth/me")) {
    body = user;
  } else if (pathname === "/api/v1/portfolios" && method === "GET") {
    body = portfolio ? [portfolio] : [];
  } else if (pathname === "/api/v1/portfolios" && method === "POST") {
    const data = request.postDataJSON() as { name: string; starting_cash: string };
    const created: Portfolio = {
      id: "portfolio-1",
      name: data.name,
      starting_cash: data.starting_cash,
      cash: data.starting_cash,
      market_value: "0",
      equity: data.starting_cash,
      realized_pnl: "0",
      unrealized_pnl: "0",
      holdings: [],
      created_at: "2025-01-01T00:00:00Z",
    };
    state.setPortfolio(created);
    status = 201;
    body = created;
  } else if (pathname === "/api/v1/datasets/inspect") {
    body = {
      inspection: {
        dataset_path: "game_daily_bars/year=2025/data.parquet",
        rows: 2,
        first_session: "2025-01-02",
        last_session: "2025-01-03",
        session_count: 2,
        instruments: [
          {
            instrument: {
              instrument_key: "key-a",
              source_dataset: "fixture",
              category: "equity",
              symbol: "ACME",
            },
            first_date: "2025-01-02",
            last_date: "2025-01-03",
          },
        ],
      },
      dataset_version: "fixture-version",
    };
  } else if (pathname === "/api/v1/sessions" && method === "GET") {
    body = { items: session ? [session] : [], limit: 100, offset: 0, total: session ? 1 : 0 };
  } else if (pathname === "/api/v1/sessions" && method === "POST") {
    const data = request.postDataJSON() as {
      portfolio_id: string;
      dataset_path: string;
      start_date: string;
      end_date: string;
      instrument_keys: string[];
      transaction_fee: string;
      slippage_bps: string;
      maximum_order_quantity: number | null;
      benchmark_instrument_key: string | null;
    };
    const created: SimulationSession = {
      id: "session-1",
      portfolio_id: data.portfolio_id,
      dataset_path: data.dataset_path,
      dataset_version: "fixture-version",
      status: "created",
      current_date: null,
      config: {
        start_date: data.start_date,
        end_date: data.end_date,
        instrument_keys: data.instrument_keys,
        starting_cash: portfolio?.starting_cash ?? "50000",
        transaction_fee: data.transaction_fee,
        slippage_bps: data.slippage_bps,
        maximum_order_quantity: data.maximum_order_quantity,
        benchmark_instrument_key: data.benchmark_instrument_key,
      },
      metrics: {
        starting_equity: portfolio?.starting_cash ?? "50000",
        ending_equity: portfolio?.starting_cash ?? "50000",
        total_return: "0",
        maximum_drawdown: "0",
        benchmark_return: null,
        excess_return: null,
        completed_sessions: 0,
      },
      positions: [],
      current_market_data: {},
      latest_snapshot: null,
      version: 1,
      created_at: "2025-01-01T00:00:00Z",
      updated_at: "2025-01-01T00:00:00Z",
    };
    state.setSession(created);
    status = 201;
    body = created;
  } else if (pathname.endsWith("/market-data")) {
    const visible = bars.filter(
      (bar) => session?.current_date && bar.trade_date <= session.current_date,
    );
    const offset = Number(searchParams.get("offset") ?? 0);
    body = { items: visible.slice(offset, offset + 100), limit: 100, offset, total: visible.length };
  } else if (pathname.endsWith("/orders") && method === "GET") {
    body = { items: state.orders, limit: 100, offset: 0, total: state.orders.length };
  } else if (pathname.endsWith("/orders") && method === "POST") {
    const data = request.postDataJSON() as {
      instrument_key: string;
      side: "buy" | "sell";
      order_type: "market" | "limit";
      quantity: number;
      limit_price?: string;
    };
    const order: Order = {
      id: "order-1",
      session_id: session?.id ?? "session-1",
      engine_order_id: "ORD-00000001",
      instrument_key: data.instrument_key,
      side: data.side,
      order_type: data.order_type,
      quantity: data.quantity,
      status: "pending",
      submitted_at: session?.current_date ?? null,
      payload: data,
    };
    state.orders.push(order);
    status = 201;
    body = order;
  } else if (pathname.endsWith("/executions")) {
    body = { items: state.executions, limit: 100, offset: 0, total: state.executions.length };
  } else if (pathname.endsWith("/snapshots")) {
    body = { items: state.snapshots, limit: 100, offset: 0, total: state.snapshots.length };
  } else if (pathname.endsWith("/performance")) {
    body = {
      simulation_id: session?.id ?? null,
      metrics: session?.metrics ?? null,
      items: state.snapshots,
      limit: 100,
      offset: 0,
      total: state.snapshots.length,
    };
  } else if (/\/sessions\/[^/]+\/(start|pause|resume|advance|finish)$/.test(pathname)) {
    const action = pathname.split("/").at(-1);
    if (session) {
      if (action === "start" || action === "resume") session.status = "running";
      if (action === "pause") session.status = "paused";
      if (action === "finish") session.status = "finished";
      if (action === "advance") {
        const index = session.current_date === "2025-01-02" ? 1 : 0;
        const bar = bars[index];
        session.current_date = bar.trade_date;
        session.current_market_data = { "key-a": bar };
        const snapshot: Snapshot = {
          trade_date: bar.trade_date,
          cash: index === 0 ? "50000" : "49977",
          market_value: index === 0 ? "0" : "23",
          equity: index === 0 ? "50000" : "50000",
          realized_pnl: "0",
          unrealized_pnl: "0",
          daily_return: index === 0 ? "0" : "0",
          missing_instruments: [],
          positions: index === 0 ? [] : [{ instrument_key: "key-a", quantity: 2, average_cost: "11.5" }],
        };
        state.snapshots.push(snapshot);
        session.latest_snapshot = snapshot;
        session.positions = snapshot.positions;
        session.metrics.completed_sessions = index + 1;
        if (index === 1) {
          session.status = "finished";
          session.metrics.ending_equity = "50000";
          session.metrics.total_return = "0";
          if (state.orders.length > 0) {
            state.orders[0].status = "filled";
            state.executions.push({
              id: "execution-1",
              session_id: session.id,
              engine_order_id: state.orders[0].engine_order_id,
              engine_execution_id: "EXE-00000001",
              instrument_key: "key-a",
              executed_at: bar.trade_date,
              side: "buy",
              quantity: state.orders[0].quantity,
              price: "11.5",
              fee: "0",
              slippage: "0",
            });
          }
        }
      }
      session.version += 1;
      session.updated_at = `${session.current_date ?? "2025-01-01"}T00:00:00Z`;
    }
    body = { session, result: null };
  } else if (pathname === "/api/v1/sessions/session-1") {
    body = session;
  } else if (pathname === "/api/v1/portfolios/portfolio-1/performance") {
    body = {
      simulation_id: session?.id ?? null,
      metrics: session?.metrics ?? null,
      items: state.snapshots,
      limit: 100,
      offset: 0,
      total: state.snapshots.length,
    };
  } else if (pathname === "/api/v1/portfolios/portfolio-1") {
    body = portfolio;
  } else if (/\/sessions\/[^/]+\/orders\/[^/]+\/cancel$/.test(pathname)) {
    body = state.orders[0];
  }

  await route.fulfill({
    status,
    contentType: "application/json",
    body: JSON.stringify(body),
  });
}
