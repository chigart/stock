import { useRef, useState, type FormEvent } from "react";
import { api } from "../api/client";
import type {
  Execution,
  Order,
  OrderCreateRequest,
  SimulationSession,
} from "../api/types";
import {
  errorMessage,
  formatCurrency,
  instrumentSymbol,
} from "../lib/format";
import { ErrorMessage } from "./StatusMessage";
import { OrderStatusList } from "./OrderStatusList";

export function OrderEntry({
  session,
  instrumentKey,
  estimatedPrice,
  token,
  orders,
  executions,
  onSubmitted,
}: {
  session: SimulationSession;
  instrumentKey: string;
  estimatedPrice: string | null;
  token: string;
  orders: Order[];
  executions: Execution[];
  onSubmitted: () => void;
}) {
  const [side, setSide] = useState<"buy" | "sell">("buy");
  const [orderType, setOrderType] = useState<"market" | "limit">("market");
  const [quantity, setQuantity] = useState("1");
  const [limitPrice, setLimitPrice] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [submittedOrder, setSubmittedOrder] = useState<Order | null>(null);
  const idempotencyAttempt = useRef<{ signature: string; key: string } | null>(null);

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(null);
    if (orderType === "limit" && !limitPrice) {
      setError("Enter a limit price for this order.");
      return;
    }
    const body: OrderCreateRequest = {
      instrument_key: instrumentKey,
      side,
      order_type: orderType,
      quantity: Number(quantity),
      ...(orderType === "limit" ? { limit_price: limitPrice } : {}),
    };
    const signature = JSON.stringify(body);
    if (idempotencyAttempt.current?.signature !== signature) {
      idempotencyAttempt.current = { signature, key: crypto.randomUUID() };
    }
    setSubmitting(true);
    try {
      const order = await api.createOrder(
        session.id,
        body,
        token,
        idempotencyAttempt.current.key,
      );
      idempotencyAttempt.current = null;
      setSubmittedOrder(order);
      onSubmitted();
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setSubmitting(false);
    }
  }

  const displayedOrders =
    submittedOrder &&
    !orders.some(
      (order) => order.engine_order_id === submittedOrder.engine_order_id,
    )
      ? [...orders, submittedOrder]
      : orders;
  const referencePrice =
    orderType === "limit" ? Number(limitPrice) : Number(estimatedPrice);
  const estimatedTotal =
    Number(quantity) > 0 &&
    Number.isFinite(referencePrice) &&
    referencePrice > 0
      ? Number(quantity) * referencePrice
      : null;

  return (
    <form className="panel form-stack order-form" onSubmit={handleSubmit}>
      <div>
        <p className="eyebrow">YOUR NEXT MOVE</p>
        <h2>Make a trade</h2>
        <p className="order-selected-stock" aria-live="polite">
          Trading {instrumentSymbol(session.instruments, instrumentKey)}
        </p>
      </div>
      {error && <ErrorMessage message={error} />}
      <div className="trade-side-toggle" aria-label="Choose whether to buy or sell">
        <button
          className={side === "buy" ? "trade-side-active" : ""}
          type="button"
          onClick={() => setSide("buy")}
        >
          Buy
        </button>
        <button
          className={side === "sell" ? "trade-side-active" : ""}
          type="button"
          onClick={() => setSide("sell")}
        >
          Sell
        </button>
      </div>
      <div className="field-pair">
        <label htmlFor="trade-quantity">
          Shares
          <input
            id="trade-quantity"
            type="number"
            min="1"
            max={session.config.maximum_order_quantity ?? 1_000_000_000}
            step="1"
            required
            value={quantity}
            onChange={(event) => setQuantity(event.target.value)}
          />
        </label>
        <label htmlFor="trade-order-type">
          Order type
          <select
            id="trade-order-type"
            value={orderType}
            onChange={(event) => setOrderType(event.target.value as "market" | "limit")}
          >
            <option value="market">Market · next open</option>
            <option value="limit">Limit · set a price</option>
          </select>
        </label>
      </div>
      {orderType === "limit" && (
        <label htmlFor="trade-limit-price">
          Maximum price per share
          <input
            id="trade-limit-price"
            type="number"
            min="0.00000001"
            step="any"
            required
            value={limitPrice}
            onChange={(event) => setLimitPrice(event.target.value)}
          />
        </label>
      )}
      <p className="field-hint">
        A market order uses the next trading day’s opening price. You’ll see the
        exact price here after you advance the day.
      </p>
      <p className="order-estimate" aria-live="polite">
        Approx. {side === "buy" ? "trade cost" : "sale proceeds"} (USD):{" "}
        {estimatedTotal === null
          ? "unavailable until a price is observed"
          : formatCurrency(estimatedTotal)}
        {orderType === "market" && estimatedTotal !== null
          ? " · based on last observed close"
          : orderType === "limit" && estimatedTotal !== null
            ? " · based on limit price"
          : ""}
      </p>
      <button className="button button-primary button-wide" disabled={submitting}>
        {submitting ? "Placing trade…" : side === "buy" ? "Buy shares" : "Sell shares"}
      </button>
      <OrderStatusList
        orders={displayedOrders}
        executions={executions}
        instruments={session.instruments}
        currentDate={session.current_date}
        latestOrderId={orders.at(-1)?.id ?? submittedOrder?.id}
      />
    </form>
  );
}
