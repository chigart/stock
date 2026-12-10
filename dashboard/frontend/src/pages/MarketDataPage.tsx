import { useState, type FormEvent } from "react";
import { EventTable } from "../components/EventTable";
import { useDashboard } from "../dashboard-context";

export function MarketDataPage() {
  const { events, refreshEvents } = useDashboard();
  const [symbol, setSymbol] = useState("");
  const [eventType, setEventType] = useState("");
  const [sinceMinutes, setSinceMinutes] = useState("60");
  const [error, setError] = useState<string | null>(null);

  async function applyFilters(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const params = new URLSearchParams();
    if (symbol.trim()) params.set("symbol", symbol.trim().toUpperCase());
    if (eventType) params.set("event_type", eventType);
    params.set("since_minutes", sinceMinutes);
    params.set("limit", "100");
    try {
      await refreshEvents(params);
      setError(null);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Market data is unavailable");
    }
  }

  return (
    <section>
      <div className="page-heading">
        <div>
          <p className="eyebrow">ClickHouse | processed topics</p>
          <h1>Market data</h1>
          <p className="muted">Only successfully processed market events appear here.</p>
        </div>
      </div>
      <section className="panel">
        <form className="filter-form" onSubmit={(event) => void applyFilters(event)}>
          <label>
            Symbol
            <input
              aria-label="Symbol"
              maxLength={16}
              onChange={(event) => setSymbol(event.target.value)}
              placeholder="All symbols"
              value={symbol}
            />
          </label>
          <label>
            Event type
            <select
              aria-label="Event type"
              onChange={(event) => setEventType(event.target.value)}
              value={eventType}
            >
              <option value="">All types</option>
              <option value="trade">Trades</option>
              <option value="quote">Quotes</option>
              <option value="bar">Bars</option>
            </select>
          </label>
          <label>
            Time range
            <select
              aria-label="Time range"
              onChange={(event) => setSinceMinutes(event.target.value)}
              value={sinceMinutes}
            >
              <option value="15">Last 15 minutes</option>
              <option value="60">Last hour</option>
              <option value="360">Last 6 hours</option>
              <option value="1440">Last 24 hours</option>
            </select>
          </label>
          <button className="button" type="submit">Apply filters</button>
        </form>
        {error && <div className="notice notice-error">{error}</div>}
        <EventTable events={events} />
      </section>
    </section>
  );
}
