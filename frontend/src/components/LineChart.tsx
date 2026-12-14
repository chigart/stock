import {
  CartesianGrid,
  Line,
  LineChart as RechartsLineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { formatCurrency, formatPercent } from "../lib/format";
import { EmptyState } from "./StatusMessage";

export interface ChartPoint {
  date: string;
  value: number;
}

export function LineChart({
  title,
  data,
  kind = "currency",
  tone = "primary",
  className = "",
  animate = false,
}: {
  title: string;
  data: ChartPoint[];
  kind?: "currency" | "percent";
  tone?: "primary" | "blue" | "warning";
  className?: string;
  animate?: boolean;
}) {
  return (
    <section className={`panel chart-panel chart-tone-${tone} ${className}`}>
      <div className="panel-heading">
        <div>
          <p className="eyebrow">HISTORICAL</p>
          <h2>{title}</h2>
        </div>
        {data.length > 0 && (
          <span className="chart-caption">{data.length} observed sessions</span>
        )}
      </div>
      {data.length === 0 ? (
        <EmptyState
          title="No observed data yet"
          description="Market history appears as the simulation advances."
        />
      ) : (
        <div className="chart-canvas">
          <ResponsiveContainer width="100%" height="100%">
            <RechartsLineChart data={data} margin={{ top: 8, right: 12, bottom: 4, left: 8 }}>
              <CartesianGrid stroke="var(--color-chart-grid)" strokeDasharray="3 5" vertical={false} />
              <XAxis
                dataKey="date"
                tick={{ fill: "var(--color-chart-axis)", fontSize: 11 }}
                tickLine={false}
                axisLine={false}
                minTickGap={32}
              />
              <YAxis
                tick={{ fill: "var(--color-chart-axis)", fontSize: 11 }}
                tickLine={false}
                axisLine={false}
                width={70}
                tickFormatter={(value: number) =>
                  kind === "currency"
                    ? `$${value.toLocaleString(undefined, { maximumFractionDigits: 0 })}`
                    : formatPercent(value)
                }
              />
              <Tooltip
                shared={false}
                contentStyle={{
                  background: "var(--color-tooltip)",
                  border: "1px solid var(--color-border-tooltip)",
                  borderRadius: 8,
                  color: "var(--color-text)",
                }}
                labelStyle={{ color: "var(--color-chart-tooltip-label)" }}
                labelFormatter={(label) => `Date: ${String(label)}`}
                formatter={(value) => [
                  kind === "currency"
                    ? formatCurrency(Number(value))
                    : formatPercent(Number(value)),
                  title,
                ]}
              />
              <Line
                type="monotone"
                dataKey="value"
                stroke="var(--chart-line-color)"
                strokeWidth={2.25}
                dot={false}
                activeDot={{
                  r: 4,
                  fill: "var(--chart-line-color)",
                  stroke: "var(--color-chart-dot-outline)",
                  strokeWidth: 2,
                }}
                isAnimationActive={animate}
                animationDuration={450}
              />
            </RechartsLineChart>
          </ResponsiveContainer>
        </div>
      )}
    </section>
  );
}
