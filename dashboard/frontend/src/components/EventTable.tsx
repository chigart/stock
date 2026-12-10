import type { MarketEvent } from "../api";

function eventValue(event: MarketEvent): string {
  if (event.event_type === "trade") {
    return `${event.price ?? "-"} x ${event.quantity ?? "-"}`;
  }
  if (event.event_type === "quote") {
    return `Bid ${event.bid_price ?? "-"} (${event.bid_size ?? "-"}) | Ask ${event.ask_price ?? "-"} (${event.ask_size ?? "-"})`;
  }
  return `O ${event.open ?? "-"} | H ${event.high ?? "-"} | L ${event.low ?? "-"} | C ${event.close ?? "-"} | V ${event.volume ?? "-"}`;
}

export function EventTable({ events }: { events: MarketEvent[] }) {
  if (events.length === 0) {
    return <p className="empty-state">No processed market events for these filters.</p>;
  }
  return (
    <div className="table-scroll">
      <table>
        <thead>
          <tr><th>Event time (UTC)</th><th>Symbol</th><th>Type</th><th>Market values</th></tr>
        </thead>
        <tbody>
          {events.map((event, index) => (
            <tr key={`${event.event_time}-${event.symbol}-${event.event_type}-${index}`}>
              <td className="mono">{event.event_time}</td>
              <td><strong>{event.symbol}</strong></td>
              <td><span className="event-type">{event.event_type}</span></td>
              <td>{eventValue(event)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
