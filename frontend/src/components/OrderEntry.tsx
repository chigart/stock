import { useRef, useState, type FormEvent } from "react";
import { api } from "../api/client";
import type { OrderCreateRequest, SimulationSession } from "../api/types";
import { errorMessage } from "../lib/format";
import { ErrorMessage } from "./StatusMessage";

export function OrderEntry({
  session,
  token,
  onSubmitted,
}: {
  session: SimulationSession;
  token: string;
  onSubmitted: () => void;
}) {
  const [instrumentKey, setInstrumentKey] = useState(
    session.config.instrument_keys[0] ?? "",
  );
  const [side, setSide] = useState<"buy" | "sell">("buy");
  const [orderType, setOrderType] = useState<"market" | "limit">("market");
  const [quantity, setQuantity] = useState("1");
  const [limitPrice, setLimitPrice] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const idempotencyAttempt = useRef<{ signature: string; key: string } | null>(null);

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setError(null);
    setNotice(null);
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
      setNotice(`${order.engine_order_id} submitted · ${order.status}`);
      onSubmitted();
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <form className="panel form-stack order-form" onSubmit={handleSubmit}>
      <div>
        <p className="eyebrow">PLACE ORDER</p>
        <h2>Order ticket</h2>
      </div>
      {error && <ErrorMessage message={error} />}
      {notice && <div className="notice notice-success" role="status">{notice}</div>}
      <label>
        Instrument
        <select
          value={instrumentKey}
          onChange={(event) => setInstrumentKey(event.target.value)}
          required
        >
          {session.config.instrument_keys.map((key) => (
            <option value={key} key={key}>{key}</option>
          ))}
        </select>
      </label>
      <div className="field-pair">
        <label>
          Side
          <select value={side} onChange={(event) => setSide(event.target.value as "buy" | "sell")}>
            <option value="buy">Buy</option>
            <option value="sell">Sell</option>
          </select>
        </label>
        <label>
          Type
          <select
            value={orderType}
            onChange={(event) => setOrderType(event.target.value as "market" | "limit")}
          >
            <option value="market">Market</option>
            <option value="limit">Limit</option>
          </select>
        </label>
      </div>
      <div className="field-pair">
        <label>
          Quantity
          <input
            type="number"
            min="1"
            max={session.config.maximum_order_quantity ?? 1_000_000_000}
            step="1"
            required
            value={quantity}
            onChange={(event) => setQuantity(event.target.value)}
          />
        </label>
        {orderType === "limit" && (
          <label>
            Limit price
            <input
              type="number"
              min="0.00000001"
              step="any"
              required
              value={limitPrice}
              onChange={(event) => setLimitPrice(event.target.value)}
            />
          </label>
        )}
      </div>
      <p className="field-hint">
        Orders execute against the next eligible observed market session. The API validates
        buying power, holdings, fees, and slippage.
      </p>
      <button className="button button-primary button-wide" disabled={submitting}>
        {submitting ? "Submitting…" : "Submit order"}
      </button>
    </form>
  );
}
