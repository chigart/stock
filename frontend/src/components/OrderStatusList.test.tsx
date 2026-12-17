import { cleanup, render } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import type { Execution, Instrument, Order } from "../api/types";
import { OrderStatusList } from "./OrderStatusList";

afterEach(cleanup);

const instruments: Instrument[] = [
  {
    instrument_key: "key-a",
    source_dataset: "test",
    category: "nasdaq",
    symbol: "AAA",
  },
  {
    instrument_key: "key-b",
    source_dataset: "test",
    category: "nasdaq",
    symbol: "BBB",
  },
  {
    instrument_key: "key-c",
    source_dataset: "test",
    category: "nasdaq",
    symbol: "CCC",
  },
];

const orders: Order[] = [
  {
    id: "order-2",
    session_id: "session-1",
    engine_order_id: "ORD-00000002",
    instrument_key: "key-b",
    side: "buy",
    order_type: "market",
    quantity: 2,
    status: "pending",
    submitted_at: "2025-01-02",
    payload: { eligible_on: "2025-01-03" },
  },
  {
    id: "order-1",
    session_id: "session-1",
    engine_order_id: "ORD-00000001",
    instrument_key: "key-a",
    side: "buy",
    order_type: "market",
    quantity: 1,
    status: "pending",
    submitted_at: "2025-01-02",
    payload: { eligible_on: "2025-01-03" },
  },
  {
    id: "order-3",
    session_id: "session-1",
    engine_order_id: "ORD-00000003",
    instrument_key: "key-c",
    side: "buy",
    order_type: "market",
    quantity: 3,
    status: "filled",
    submitted_at: "2025-01-02",
    payload: {},
  },
  {
    id: "order-4",
    session_id: "session-1",
    engine_order_id: "ORD-00000004",
    instrument_key: "key-a",
    side: "buy",
    order_type: "market",
    quantity: 4,
    status: "filled",
    submitted_at: "2025-01-01",
    payload: {},
  },
  {
    id: "order-5",
    session_id: "session-1",
    engine_order_id: "ORD-00000005",
    instrument_key: "key-b",
    side: "buy",
    order_type: "market",
    quantity: 50,
    status: "rejected",
    submitted_at: "2025-01-03",
    payload: { reason: "estimated order cost exceeds available cash" },
  },
];

const executions: Execution[] = [
  {
    id: "execution-3",
    session_id: "session-1",
    engine_order_id: "ORD-00000003",
    engine_execution_id: "EXE-00000003",
    instrument_key: "key-c",
    executed_at: "2025-01-03",
    side: "buy",
    quantity: 3,
    price: "12.5",
    fee: "0",
    slippage: "0",
  },
  {
    id: "execution-4",
    session_id: "session-1",
    engine_order_id: "ORD-00000004",
    engine_execution_id: "EXE-00000004",
    instrument_key: "key-a",
    executed_at: "2025-01-02",
    side: "buy",
    quantity: 4,
    price: "10",
    fee: "0",
    slippage: "0",
  },
];

describe("OrderStatusList", () => {
  it("shows all pending orders oldest-first and only fills from the current day", () => {
    const view = render(
      <OrderStatusList
        orders={orders}
        executions={executions}
        instruments={instruments}
        currentDate="2025-01-03"
        latestOrderId="order-5"
      />,
    );

    expect(view.container.querySelectorAll(".trade-result")).toHaveLength(4);
    expect(view.container.textContent).toContain("Buy AAA");
    expect(view.container.textContent).toContain("Buy BBB");
    expect(view.container.textContent).toContain("Buy CCC");
    const results = [...view.container.querySelectorAll(".trade-result")];
    expect(results.map((result) => result.textContent)).toEqual([
      expect.stringContaining("Buy AAA"),
      expect.stringContaining("Buy BBB"),
      expect.stringContaining("Buy CCC"),
      expect.stringContaining("estimated order cost exceeds available cash"),
    ]);
    expect(view.container.textContent).toContain("$12.50");
    expect(view.container.textContent).not.toContain("Filled 4 shares");

    view.rerender(
      <OrderStatusList
        orders={orders}
        executions={executions}
        instruments={instruments}
        currentDate="2025-01-04"
        latestOrderId="order-5"
      />,
    );
    expect(view.container.querySelectorAll(".trade-result")).toHaveLength(2);
    expect(view.container.textContent).not.toContain("Buy CCC");
  });
});
