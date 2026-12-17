import type { Execution, Instrument, Order } from "../api/types";
import {
  formatCurrency,
  formatDate,
  instrumentSymbol,
} from "../lib/format";

export function OrderStatusList({
  orders,
  executions,
  instruments,
  currentDate,
  latestOrderId,
}: {
  orders: Order[];
  executions: Execution[];
  instruments: Instrument[];
  currentDate: string | null;
  latestOrderId?: string;
}) {
  const visibleOrders = orders
    .filter(
      (order) =>
        order.status === "pending" ||
        (order.status === "filled" &&
          executions.some(
            (execution) =>
              execution.engine_order_id === order.engine_order_id &&
              execution.executed_at === currentDate,
          )) ||
        (order.id === latestOrderId &&
          (order.status === "rejected" || order.status === "cancelled") &&
          (currentDate === null || order.submitted_at === currentDate)),
    )
    .sort((first, second) =>
      first.engine_order_id.localeCompare(second.engine_order_id),
    );

  if (visibleOrders.length === 0) return null;

  return (
    <div className="trade-order-updates" aria-label="Order updates">
      {visibleOrders.map((order) => {
        const execution =
          order.status === "filled"
            ? executions.find(
                (item) =>
                  item.engine_order_id === order.engine_order_id &&
                  item.executed_at === currentDate,
              )
            : undefined;
        const eligibleOn =
          typeof order.payload.eligible_on === "string"
            ? order.payload.eligible_on
            : null;

        return (
          <div
            key={order.id}
            className={`trade-result trade-result-${order.status}`}
            role="status"
            aria-live="polite"
          >
            <div className="trade-result-heading">
              <strong>
                {order.side === "buy" ? "Buy" : "Sell"}{" "}
                {instrumentSymbol(instruments, order.instrument_key)}
              </strong>
              <span className={`status-pill status-${order.status}`}>
                {order.status === "pending"
                  ? "Waiting for next day"
                  : order.status}
              </span>
            </div>
            {execution ? (
              <p>
                Filled {execution.quantity.toLocaleString()} shares at{" "}
                <strong>{formatCurrency(execution.price)}</strong> on{" "}
                {formatDate(execution.executed_at)}.
              </p>
            ) : order.status === "rejected" || order.status === "cancelled" ? (
              <p>
                {typeof order.payload.reason === "string"
                  ? order.payload.reason
                  : "This order could not be completed."}
              </p>
            ) : (
              <p>
                Your order is queued
                {eligibleOn
                  ? ` for ${formatDate(eligibleOn)}`
                  : " for the next trading day"}.
                Advance the day to see the actual opening price here.
              </p>
            )}
          </div>
        );
      })}
    </div>
  );
}
