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
    trade_date: "2025-01-01",
    instrument_key: "key-a",
    open: "9",
    high: "11",
    low: "8",
    close: "10",
    volume: "900",
  },
  {
    trade_date: "2025-01-01",
    instrument_key: "key-b",
    open: "22",
    high: "23",
    low: "21",
    close: "22",
    volume: "900",
  },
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
    trade_date: "2025-01-02",
    instrument_key: "key-b",
    open: "19",
    high: "21",
    low: "18",
    close: "20",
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
  {
    trade_date: "2025-01-03",
    instrument_key: "key-b",
    open: "20",
    high: "21",
    low: "18",
    close: "19",
    volume: "1200",
  },
];

test("starts and plays a beginner game without manual portfolio setup", async ({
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
  await expect(page.getByRole("heading", { name: /Every great investor/ })).toBeVisible();

  await page.getByRole("button", { name: "Play COVID-19 crash" }).click();
  await expect(page.getByText("MARKET CHALLENGE")).toBeVisible();
  await expect(page.getByText("Market open · Jan 2, 2025")).toBeVisible();
  await expect(page.getByRole("heading", { name: "ACME", exact: true })).toBeVisible();
  await expect(page.getByText("Today’s close · $10.50")).toBeVisible();
  const priceLine = page.locator(".game-price-chart .recharts-line-curve");
  await expect(priceLine).toBeVisible();
  const hoverLinePoint = async (fraction: number) => {
    const point = await priceLine.evaluate((element, position) => {
      const path = element as SVGPathElement;
      const pathPoint = path.getPointAtLength(path.getTotalLength() * position);
      const screenPoint = new DOMPoint(pathPoint.x, pathPoint.y).matrixTransform(
        path.getScreenCTM()!,
      );
      return { x: screenPoint.x, y: screenPoint.y };
    }, fraction);
    await page.mouse.move(point.x, point.y);
  };
  const chartTooltip = page.locator(".game-price-chart .recharts-tooltip-wrapper");
  await hoverLinePoint(0);
  await expect(chartTooltip).toContainText("Date: 2025-01-01");
  await expect(chartTooltip).toContainText("$10.00");
  await hoverLinePoint(1);
  await expect(chartTooltip).toContainText("Date: 2025-01-02");
  await expect(chartTooltip).toContainText("$10.50");
  const tickerOptions = page.locator(".game-ticker-picker option");
  await expect(tickerOptions).toHaveText(["ACME +5.00%", "BETA -9.09%"]);
  await expect(page.locator('option[value="key-a"]')).toHaveCSS(
    "color",
    "rgb(38, 133, 94)",
  );
  await expect(page.locator('option[value="key-b"]')).toHaveCSS(
    "color",
    "rgb(212, 77, 71)",
  );
  await page.getByLabel("Stock").selectOption("key-b");
  await expect(page.getByRole("heading", { name: "BETA", exact: true })).toBeVisible();
  await expect(page.getByText("Today’s close · $20.00")).toBeVisible();
  await expect(page.locator(".order-selected-stock")).toHaveText("Trading BETA");

  await page.getByLabel("Shares").fill("2");
  await page.getByRole("button", { name: "Buy shares" }).click();
  expect(orders[0]?.instrument_key).toBe("key-b");
  await expect(page.locator(".trade-result")).toContainText("Waiting for next day");
  await expect(page.locator(".trade-result")).toContainText("Jan 3, 2025");
  await page.getByRole("button", { name: "Advance one day" }).first().click();
  await expect(page.locator(".game-waiting-card")).toContainText("$20.00");
  await expect(page.locator(".game-waiting-card")).toContainText("Jan 3, 2025");

  await page.reload();
  await expect(page.getByRole("heading", { name: "ACME", exact: true })).toBeVisible();
  await expect(page.locator(".game-waiting-card")).toContainText("$20.00");
  const contentWidth = await page.evaluate(
    () => document.documentElement.clientWidth,
  );
  await expect(page.locator("html")).toHaveCSS("scrollbar-gutter", "stable");
  await page.getByText("Trade history, results & beginner tips").click();
  await expect(page.getByRole("heading", { name: "Trade results" })).toBeVisible();
  expect(
    await page.evaluate(() => document.documentElement.clientWidth),
  ).toBe(contentWidth);
  await page.getByRole("link", { name: "← Game lobby" }).click();
  await page.getByText("Your saved games and portfolios").click();
  await expect(page.getByText("2 stocks")).toBeVisible();
  await page.getByRole("link", { name: /Starter Portfolio/ }).click();
  await expect(page.getByRole("heading", { name: "Starter Portfolio" })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Performance summary" })).toBeVisible();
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
      instruments: [],
      simulation_available: true,
      created_at: "2025-01-01T00:00:00Z",
    };
    state.setPortfolio(created);
    status = 201;
    body = created;
  } else if (pathname === "/api/v1/datasets/inspect") {
    body = {
      inspection: {
        dataset_path: "game_daily_bars/year=2025/data.parquet",
        rows: 6,
        first_session: "2025-01-01",
        last_session: "2025-01-03",
        session_count: 3,
        instruments: [
          {
            instrument: {
              instrument_key: "key-a",
              source_dataset: "fixture",
              category: "equity",
              symbol: "ACME",
            },
            first_date: "2025-01-01",
            last_date: "2025-01-03",
          },
          {
            instrument: {
              instrument_key: "key-b",
              source_dataset: "fixture",
              category: "equity",
              symbol: "BETA",
            },
            first_date: "2025-01-01",
            last_date: "2025-01-03",
          },
        ],
      },
      dataset_version: "fixture-version",
    };
  } else if (pathname === "/api/v1/sessions/quick-start-options") {
    body = {
      dataset_version: "fixture-version",
      default_preset_id: "covid_crash",
      presets: [
        {
          id: "covid_crash",
          title: "COVID-19 crash",
          description: "Trade through a fast-moving market.",
          start_date: "2025-01-02",
          end_date: "2025-01-03",
          instrument_count: 2,
        },
      ],
    };
  } else if (pathname === "/api/v1/sessions" && method === "GET") {
    const items = session
      ? [{ ...session, instruments: [], simulation_available: true }]
      : [];
    body = { items, limit: 100, offset: 0, total: session ? 1 : 0 };
  } else if (pathname === "/api/v1/sessions/quick-start" && method === "POST") {
    if (!portfolio) {
      const starter: Portfolio = {
        id: "portfolio-1",
        name: "Starter Portfolio",
        starting_cash: "100000",
        cash: "100000",
        market_value: "0",
        equity: "100000",
        realized_pnl: "0",
        unrealized_pnl: "0",
        holdings: [],
        instruments: [],
        simulation_available: true,
        created_at: "2025-01-01T00:00:00Z",
      };
      state.setPortfolio(starter);
    }
    const firstBar = bars.find(
      (bar) => bar.trade_date === "2025-01-02" && bar.instrument_key === "key-a",
    )!;
    const firstSnapshot: Snapshot = {
      trade_date: firstBar.trade_date,
      cash: "100000",
      market_value: "0",
      equity: "100000",
      realized_pnl: "0",
      unrealized_pnl: "0",
      daily_return: "0",
      missing_instruments: [],
      positions: [],
    };
    const created: SimulationSession = {
      id: "session-1",
      portfolio_id: portfolio?.id ?? "portfolio-1",
      dataset_path: "game_daily_bars/year=2025/data.parquet",
      dataset_version: "fixture-version",
      status: "running",
      current_date: firstBar.trade_date,
      config: {
        start_date: "2025-01-02",
        end_date: "2025-01-03",
        instrument_keys: ["key-a", "key-b"],
        starting_cash: "100000",
        transaction_fee: "0",
        slippage_bps: "0",
        maximum_order_quantity: null,
        benchmark_instrument_key: null,
      },
      instruments: [
        {
          instrument_key: "key-a",
          source_dataset: "fixture",
          category: "equity",
          symbol: "ACME",
        },
        {
          instrument_key: "key-b",
          source_dataset: "fixture",
          category: "equity",
          symbol: "BETA",
        },
      ],
      daily_returns: { "key-a": "0.05", "key-b": "-0.0909090909090909" },
      metrics: {
        starting_equity: "100000",
        ending_equity: "100000",
        total_return: "0",
        maximum_drawdown: "0",
        benchmark_return: null,
        excess_return: null,
        completed_sessions: 1,
      },
      positions: [],
      current_market_data: {
        "key-a": firstBar,
        "key-b": bars.find(
          (bar) => bar.trade_date === "2025-01-02" && bar.instrument_key === "key-b",
        )!,
      },
      latest_snapshot: firstSnapshot,
      version: 1,
      created_at: "2025-01-01T00:00:00Z",
      updated_at: "2025-01-02T00:00:00Z",
    };
    state.setSession(created);
    state.snapshots.push(firstSnapshot);
    status = 201;
    body = created;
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
      instruments: [
        {
          instrument_key: "key-a",
          source_dataset: "fixture",
          category: "equity",
          symbol: "ACME",
        },
      ],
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
      (bar) =>
        session?.current_date &&
        bar.trade_date <= session.current_date &&
        bar.instrument_key === searchParams.get("instrument_key"),
    );
    const offset = Number(searchParams.get("offset") ?? 0);
    const limit = Number(searchParams.get("limit") ?? 100);
    body = {
      items: visible.slice(offset, offset + limit),
      limit,
      offset,
      total: visible.length,
    };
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
      payload: { ...data, eligible_on: "2025-01-03" },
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
        const tradeDate = index === 1 ? "2025-01-03" : "2025-01-02";
        const bar = bars.find(
          (item) =>
            item.trade_date === tradeDate && item.instrument_key === "key-a",
        )!;
        const secondBar = bars.find(
          (item) =>
            item.trade_date === tradeDate && item.instrument_key === "key-b",
        )!;
        session.current_date = bar.trade_date;
        session.current_market_data = { "key-a": bar, "key-b": secondBar };
        session.daily_returns =
          index === 1
            ? { "key-a": "0.0952380952380952", "key-b": "-0.05" }
            : { "key-a": "0.05", "key-b": "-0.0909090909090909" };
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
              instrument_key: state.orders[0].instrument_key,
              executed_at: bar.trade_date,
              side: "buy",
              quantity: state.orders[0].quantity,
              price:
                state.orders[0].instrument_key === "key-b" ? "20" : "11.5",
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
