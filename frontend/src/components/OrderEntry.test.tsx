import {
  cleanup,
  fireEvent,
  render,
  waitFor,
  within,
} from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { api } from "../api/client";
import type { Execution, Order, SimulationSession } from "../api/types";
import { OrderEntry } from "./OrderEntry";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const session: SimulationSession = {
  id: "session-1",
  portfolio_id: "portfolio-1",
  dataset_path: "game_daily_bars/v1.0/test.parquet",
  dataset_version: "test-version",
  status: "running",
  current_date: "2025-01-02",
  config: {
    start_date: "2025-01-02",
    end_date: "2025-01-31",
    instrument_keys: ["key-a"],
    starting_cash: "100000",
    transaction_fee: "0",
    slippage_bps: "0",
    maximum_order_quantity: null,
    benchmark_instrument_key: null,
  },
  instruments: [
    {
      instrument_key: "key-a",
      source_dataset: "test",
      category: "nasdaq",
      symbol: "AAA",
    },
  ],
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
  current_market_data: {},
  latest_snapshot: null,
  version: 1,
  created_at: "2025-01-02T00:00:00Z",
  updated_at: "2025-01-02T00:00:00Z",
};

describe("OrderEntry", () => {
  it("shows a quote-based estimate and explicit field ids", () => {
    const view = render(
      <OrderEntry
        session={session}
        instrumentKey="key-a"
        estimatedPrice="12.50"
        token="token"
        orders={[]}
        executions={[]}
        onSubmitted={vi.fn()}
      />,
    );

    expect(view.getByLabelText("Shares")).toHaveAttribute("id", "trade-quantity");
    expect(view.getByText(/based on last observed close/)).toHaveTextContent(
      "$12.50",
    );

    fireEvent.change(view.getByLabelText("Shares"), {
      target: { value: "3" },
    });
    expect(view.getByText(/based on last observed close/)).toHaveTextContent(
      "$37.50",
    );
  });

  it("uses the entered limit price to estimate the trade total", () => {
    const view = render(
      <OrderEntry
        session={session}
        instrumentKey="key-a"
        estimatedPrice="12.50"
        token="token"
        orders={[]}
        executions={[]}
        onSubmitted={vi.fn()}
      />,
    );
    const form = within(view.container);

    fireEvent.change(form.getByLabelText("Shares"), {
      target: { value: "3" },
    });
    fireEvent.change(form.getByLabelText("Order type"), {
      target: { value: "limit" },
    });
    fireEvent.change(form.getByLabelText("Maximum price per share"), {
      target: { value: "20" },
    });

    expect(form.getByText(/based on limit price/)).toHaveTextContent("$60.00");
  });

  it("reconciles a submitted order after persistence replaces its database ID", async () => {
    const submittedOrder: Order = {
      id: "database-order-before-advance",
      session_id: session.id,
      engine_order_id: "ORD-00000001",
      instrument_key: "key-a",
      side: "buy",
      order_type: "market",
      quantity: 1,
      status: "pending",
      submitted_at: "2025-01-02",
      payload: { eligible_on: "2025-01-03" },
    };
    const refreshedOrder: Order = {
      ...submittedOrder,
      id: "database-order-after-advance",
      status: "filled",
      payload: {},
    };
    const execution: Execution = {
      id: "execution-1",
      session_id: session.id,
      engine_order_id: submittedOrder.engine_order_id,
      engine_execution_id: "EXE-00000001",
      instrument_key: "key-a",
      executed_at: "2025-01-03",
      side: "buy",
      quantity: 1,
      price: "6.13",
      fee: "0",
      slippage: "0",
    };
    const createOrder = vi
      .spyOn(api, "createOrder")
      .mockResolvedValue(submittedOrder);
    const props = {
      session,
      instrumentKey: "key-a",
      estimatedPrice: "6.13",
      token: "token",
      executions: [] as Execution[],
      onSubmitted: vi.fn(),
    };
    const view = render(<OrderEntry {...props} orders={[]} />);

    fireEvent.click(view.getByRole("button", { name: "Buy shares" }));
    await waitFor(() => expect(createOrder).toHaveBeenCalledOnce());

    view.rerender(
      <OrderEntry
        {...props}
        session={{ ...session, current_date: "2025-01-03" }}
        orders={[refreshedOrder]}
        executions={[execution]}
      />,
    );

    await waitFor(() => {
      expect(view.container.querySelectorAll(".trade-result")).toHaveLength(1);
      expect(view.container.querySelector(".trade-result")).toHaveTextContent(
        "Filled 1 shares at $6.13 on Jan 3, 2025.",
      );
    });
    expect(view.container.textContent).not.toContain("Waiting for next day");
  });
});
