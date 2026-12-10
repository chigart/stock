import type { IntegrationStatus } from "../api";

function metricValue(status: IntegrationStatus | undefined): string {
  if (!status || status.status !== "available") return "-";
  if (!Array.isArray(status.data) || status.data.length === 0) return "No sample";
  const values = status.data
    .map((item) => {
      if (typeof item !== "object" || item === null || !("value" in item)) return null;
      const value = Number(item.value);
      return Number.isFinite(value) ? value : null;
    })
    .filter((value): value is number => value !== null);
  if (values.length === 0) return "No sample";
  return values.reduce((total, value) => total + value, 0).toLocaleString(undefined, {
    maximumFractionDigits: 1,
  });
}

export function MetricCard({
  label,
  metric,
  suffix = "",
}: {
  label: string;
  metric?: IntegrationStatus;
  suffix?: string;
}) {
  return (
    <article className="metric-card">
      <span className="metric-label">{label}</span>
      <strong>{metricValue(metric)}{suffix}</strong>
      {metric?.status === "unavailable" && <small>{metric.error}</small>}
    </article>
  );
}
