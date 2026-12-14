import { useState } from "react";
import { api } from "../api/client";
import type { Instrument, Order } from "../api/types";
import {
  errorMessage,
  formatCurrency,
  formatDate,
  instrumentSymbol,
} from "../lib/format";
import { ErrorMessage } from "./StatusMessage";

export function OrderHistory({
  sessionId,
  token,
  orders,
  instruments,
  onChanged,
}: {
  sessionId: string;
  token: string;
  orders: Order[];
  instruments: Instrument[];
  onChanged: () => void;
}) {
  const [statusFilter, setStatusFilter] = useState("all");
  const [instrumentFilter, setInstrumentFilter] = useState("");
  const [cancelling, setCancelling] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const filtered = orders.filter((order) => {
    const matchesStatus = statusFilter === "all" || order.status === statusFilter;
    const matchesInstrument =
      !instrumentFilter ||
      instrumentSymbol(instruments, order.instrument_key)
        .toLowerCase()
        .includes(instrumentFilter.toLowerCase());
    return matchesStatus && matchesInstrument;
  });

  async function cancel(orderId: string) {
    setCancelling(orderId);
    setError(null);
    try {
      await api.cancelOrder(sessionId, orderId, token);
      setNotice(`${orderId} cancellation submitted.`);
      onChanged();
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setCancelling(null);
    }
  }

  return (
    <section className="panel data-panel">
      <div className="panel-heading">
        <div><p className="eyebrow">ORDER LIFECYCLE</p><h2>Orders</h2></div>
        <div className="filter-row">
          <label className="sr-only" htmlFor="order-status-filter">Filter by status</label>
          <select
            id="order-status-filter"
            value={statusFilter}
            onChange={(event) => setStatusFilter(event.target.value)}
          >
            <option value="all">All statuses</option>
            <option value="pending">Pending</option>
            <option value="filled">Filled</option>
            <option value="cancelled">Cancelled</option>
            <option value="rejected">Rejected</option>
          </select>
          <label className="sr-only" htmlFor="order-instrument-filter">Filter by instrument</label>
          <input
            id="order-instrument-filter"
            type="search"
            placeholder="Instrument"
            value={instrumentFilter}
            onChange={(event) => setInstrumentFilter(event.target.value)}
          />
        </div>
      </div>
      {error && <ErrorMessage message={error} />}
      {notice && <div className="notice notice-success" role="status">{notice}</div>}
      {filtered.length === 0 ? (
        <p className="muted">{orders.length ? "No orders match these filters." : "No orders have been submitted."}</p>
      ) : (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Order</th><th>Instrument</th><th>Side / type</th><th>Quantity</th>
                <th>Limit</th><th>Submitted</th><th>Status</th><th>Validation / execution</th><th>Action</th>
              </tr>
            </thead>
            <tbody>
              {filtered.map((order) => (
                <tr key={order.id}>
                  <td>{order.engine_order_id}</td>
                  <td>{instrumentSymbol(instruments, order.instrument_key)}</td>
                  <td>{order.side} · {order.order_type}</td>
                  <td>{order.quantity.toLocaleString()}</td>
                  <td>{typeof order.payload.limit_price === "string" ? formatCurrency(order.payload.limit_price) : "—"}</td>
                  <td>{formatDate(order.submitted_at)}</td>
                  <td>
                    <span className={`status-pill status-${order.status}`}>
                      {order.status === "pending" ? "Waiting for next day" : order.status}
                    </span>
                  </td>
                  <td>
                    {typeof order.payload.reason === "string"
                      ? order.payload.reason
                      : typeof order.payload.fill_price === "string"
                        ? `Filled at ${formatCurrency(order.payload.fill_price)}`
                        : typeof order.payload.eligible_on === "string"
                          ? `Eligible ${formatDate(order.payload.eligible_on)}`
                          : "—"}
                  </td>
                  <td>
                    {order.status === "pending" && (
                      <button
                        className="button button-quiet button-small"
                        disabled={cancelling === order.engine_order_id}
                        onClick={() => void cancel(order.engine_order_id)}
                      >
                        {cancelling === order.engine_order_id ? "Cancelling…" : "Cancel"}
                      </button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <p className="table-footnote">Showing up to 100 most recent orders from the API.</p>
    </section>
  );
}
