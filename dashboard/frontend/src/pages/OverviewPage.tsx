import type { DashboardOverview } from "../api";
import { EventTable } from "../components/EventTable";
import { MetricCard } from "../components/MetricCard";
import { StatusPill } from "../components/StatusPill";
import { useDashboard } from "../dashboard-context";

const serviceNames: [string, string][] = [
  ["prometheus", "Prometheus"],
  ["airflow", "Airflow"],
  ["ingestion", "Alpaca ingestion metrics"],
  ["kafka", "Kafka"],
  ["spark", "Spark streaming"],
  ["clickhouse", "ClickHouse"],
  ["postgres", "PostgreSQL"],
  ["docker_health", "Docker health"],
  ["host", "Host metrics"],
];

const resourceNames: [string, string, string][] = [
  ["cpu_percent", "Host CPU", "%"],
  ["memory_percent", "Host memory", "%"],
  ["disk_percent", "Root disk", "%"],
  ["docker_running_containers", "Running containers", ""],
  ["kafka_consumer_lag", "Kafka consumer lag", ""],
  ["kafka_topic_messages", "Kafka retained messages", ""],
  ["kafka_messages_per_second", "Kafka offset rate", " / sec"],
];

export function OverviewPage() {
  const { overview, events, loading, lastUpdated } = useDashboard();
  const integrations = overview?.integrations ?? {};
  const resources = overview?.resources ?? {};
  const topicRows = buildTopicRows(
    resources.kafka_topic_messages,
    resources.kafka_messages_per_second,
    resources.kafka_consumer_lag,
  );
  const summaries = overview?.market_summary;
  const summaryRows =
    summaries?.status === "available" && Array.isArray(summaries.data)
      ? summaries.data.filter(
          (row): row is Record<string, unknown> =>
            typeof row === "object" && row !== null,
        )
      : [];

  return (
    <section>
      <div className="page-heading">
        <div>
          <p className="eyebrow">Data platform</p>
          <h1>Operations overview</h1>
          <p className="muted">
            Live infrastructure health and market-data pipeline activity.
          </p>
        </div>
        <span className="updated-at">
          {loading && !overview ? "Loading" : `Updated ${lastUpdated?.toLocaleTimeString() ?? "-"}`}
        </span>
      </div>

      <section className="panel">
        <div className="section-heading">
          <div>
            <p className="eyebrow">Streaming flow</p>
            <h2>Alpaca -&gt; Kafka -&gt; Spark -&gt; ClickHouse</h2>
          </div>
          <span className="fine-print">
            Test stream stays raw-only; it is not processed market data.
          </span>
        </div>
        <div className="pipeline-flow" aria-label="Market-data pipeline">
          {[
            ["Alpaca", "ingestion", "ingestion"],
            ["Kafka", "kafka", "kafka"],
            ["Spark", "spark", "spark"],
            ["ClickHouse", "clickhouse", "clickhouse"],
          ].map(([label, key, job]) => {
            const integration = integrations[key];
            const target = overview?.targets[job];
            const state =
              target !== undefined
                ? String(target) === "1"
                  ? "available"
                  : "down"
                : integration?.status ?? "unavailable";
            return (
              <div className="pipeline-node" key={key}>
                <span>{label}</span>
                <StatusPill status={state} />
              </div>
            );
          })}
        </div>
      </section>

      <div className="section-heading section-heading-spaced">
        <div>
          <p className="eyebrow">Service health</p>
          <h2>Connected services</h2>
        </div>
      </div>
      <div className="service-grid">
        {serviceNames.map(([key, label]) => {
          const entry = integrations[key];
          return (
            <article className="service-card" key={key}>
              <div>
                <span className="service-name">{label}</span>
                <StatusPill status={entry?.status ?? "unavailable"} />
              </div>
              <small>{entry?.error ?? serviceDescription(key)}</small>
            </article>
          );
        })}
      </div>

      <div className="section-heading section-heading-spaced">
        <div>
          <p className="eyebrow">Infrastructure signals</p>
          <h2>Host and stream metrics</h2>
        </div>
        <a className="text-link" href="http://localhost:3000" target="_blank" rel="noreferrer">
          Explore in Grafana -&gt;
        </a>
      </div>
      <div className="metric-grid">
        {resourceNames.map(([key, label, suffix]) => (
          <MetricCard key={key} label={label} metric={resources[key]} suffix={suffix} />
        ))}
      </div>

      <section className="panel panel-spaced">
        <div className="section-heading">
          <div>
            <p className="eyebrow">Kafka exporter</p>
            <h2>Topic throughput and consumer lag</h2>
          </div>
          <span className="fine-print">Offset rate and currently retained records</span>
        </div>
        {topicRows.length === 0 ? (
          <p className="empty-state">Kafka topic metrics are unavailable or have no samples.</p>
        ) : (
          <div className="table-scroll">
            <table>
              <thead><tr><th>Topic / consumer group</th><th>Retained records</th><th>Offset rate</th><th>Consumer lag</th></tr></thead>
              <tbody>
                {topicRows.map((row) => (
                  <tr key={row.name}>
                    <td className="mono">{row.name}</td>
                    <td>{row.retained ?? "-"}</td>
                    <td>{row.rate ?? "-"}</td>
                    <td>{row.lag ?? "-"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      <section className="panel panel-spaced">
        <div className="section-heading">
          <div>
            <p className="eyebrow">ClickHouse - last 60 minutes</p>
            <h2>Processed record counts and price summaries</h2>
          </div>
          <StatusPill status={summaries?.status ?? "unavailable"} />
        </div>
        {summaries?.error && <p className="muted">{summaries.error}</p>}
        <div className="table-scroll">
          <table>
            <thead><tr><th>Event type</th><th>Records</th><th>Latest event</th><th>Average price</th></tr></thead>
            <tbody>
              {summaryRows.map((row) => (
                <tr key={String(row.event_type)}>
                  <td>{String(row.event_type)}</td>
                  <td>{String(row.record_count ?? "-")}</td>
                  <td className="mono">{String(row.latest_event_time ?? "-")}</td>
                  <td>{String(row.average_value ?? "-")}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      <section className="panel panel-spaced">
        <div className="section-heading">
          <div>
            <p className="eyebrow">Processed market data</p>
            <h2>Recent events</h2>
          </div>
          <a className="text-link" href="/market-data">All market data -&gt;</a>
        </div>
        <EventTable events={events.slice(0, 8)} />
      </section>
    </section>
  );
}

type TopicRow = {
  name: string;
  retained: string | null;
  rate: string | null;
  lag: string | null;
};

function buildTopicRows(
  retained: DashboardOverview["resources"][string] | undefined,
  rate: DashboardOverview["resources"][string] | undefined,
  lag: DashboardOverview["resources"][string] | undefined,
): TopicRow[] {
  const rows = new Map<string, TopicRow>();
  for (const [status, kind] of [
    [retained, "retained"],
    [rate, "rate"],
    [lag, "lag"],
  ] as const) {
    if (!status || status.status !== "available" || !Array.isArray(status.data)) continue;
    for (const item of status.data) {
      if (typeof item !== "object" || item === null) continue;
      const labels = "labels" in item ? item.labels : undefined;
      const value = "value" in item ? item.value : undefined;
      if (typeof labels !== "object" || labels === null || typeof value !== "string") continue;
      const rowName =
        "topic" in labels && typeof labels.topic === "string"
          ? labels.topic
          : "consumergroup" in labels && typeof labels.consumergroup === "string"
            ? labels.consumergroup
            : "Kafka";
      const row = rows.get(rowName) ?? {
        name: rowName,
        retained: null,
        rate: null,
        lag: null,
      };
      row[kind] = Number.isFinite(Number(value))
        ? Number(value).toLocaleString(undefined, { maximumFractionDigits: 2 })
        : value;
      rows.set(rowName, row);
    }
  }
  return [...rows.values()].sort((left, right) => left.name.localeCompare(right.name));
}

function serviceDescription(key: string): string {
  const descriptions: Record<string, string> = {
    prometheus: "Metrics and exporter health",
    airflow: "DAG orchestration and run history",
    ingestion: "Alpaca stream connection and freshness",
    kafka: "Broker target and consumer metrics",
    spark: "Structured Streaming metrics",
    clickhouse: "Read-only analytics queries",
    postgres: "Transactional database exporter",
    docker_health: "Compose container health exporter",
    host: "Host resource exporter",
  };
  return descriptions[key] ?? "Service status";
}
