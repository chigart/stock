import type { DailyBar } from "../api/types";
import { formatCurrency } from "../lib/format";
import { EmptyState } from "./StatusMessage";

const WIDTH = 680;
const HEIGHT = 190;
const PLOT_LEFT = 76;
const PLOT_RIGHT = 12;
const PLOT_TOP = 10;
const PLOT_BOTTOM = 27;

function dateLabel(value: string): string {
  return new Intl.DateTimeFormat(undefined, {
    month: "short",
    day: "numeric",
    timeZone: "UTC",
  }).format(new Date(`${value}T00:00:00Z`));
}

export function CandlestickChart({
  title,
  data,
  className = "",
}: {
  title: string;
  data: DailyBar[];
  className?: string;
}) {
  const candles = data
    .map((bar) => ({
      ...bar,
      openValue: Number(bar.open),
      highValue: Number(bar.high),
      lowValue: Number(bar.low),
      closeValue: Number(bar.close),
    }))
    .filter(({ openValue, highValue, lowValue, closeValue }) =>
      [openValue, highValue, lowValue, closeValue].every(Number.isFinite),
    );

  if (candles.length === 0) {
    return (
      <section className={`panel chart-panel chart-tone-primary ${className}`}>
        <div className="panel-heading">
          <div><p className="eyebrow">HISTORICAL</p><h2>{title}</h2></div>
        </div>
        <EmptyState
          title="No observed data yet"
          description="Candlesticks appear as observed market bars become available."
        />
      </section>
    );
  }

  const minimum = Math.min(...candles.map((candle) => candle.lowValue));
  const maximum = Math.max(...candles.map((candle) => candle.highValue));
  const padding = maximum === minimum ? Math.max(Math.abs(maximum) * 0.02, 1) : 0;
  const domainMinimum = minimum - padding;
  const domainMaximum = maximum + padding;
  const plotWidth = WIDTH - PLOT_LEFT - PLOT_RIGHT;
  const plotHeight = HEIGHT - PLOT_TOP - PLOT_BOTTOM;
  const y = (price: number) =>
    PLOT_TOP + ((domainMaximum - price) / (domainMaximum - domainMinimum)) * plotHeight;
  const step = plotWidth / candles.length;
  const bodyWidth = Math.max(3, Math.min(12, step * 0.58));

  return (
    <section className={`panel chart-panel chart-tone-primary ${className}`}>
      <div className="panel-heading">
        <div><p className="eyebrow">HISTORICAL · LAST 30 DAYS</p><h2>{title}</h2></div>
        <span className="chart-caption">{candles.length} observed sessions</span>
      </div>
      <div className="chart-canvas candle-chart-canvas">
        <svg
          className="candle-chart"
          viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
          role="img"
          aria-label={`${title}, candlestick chart for the last 30 days`}
        >
          {[0, 1, 2, 3].map((index) => {
            const price = domainMaximum - ((domainMaximum - domainMinimum) * index) / 3;
            const position = PLOT_TOP + (plotHeight * index) / 3;
            return (
              <g key={index}>
                <line
                  className="candle-grid-line"
                  x1={PLOT_LEFT}
                  x2={WIDTH - PLOT_RIGHT}
                  y1={position}
                  y2={position}
                />
                <text className="candle-axis-label" x="2" y={position + 4}>
                  {formatCurrency(price)}
                </text>
              </g>
            );
          })}
          {candles.map((candle, index) => {
            const center = PLOT_LEFT + step * (index + 0.5);
            const openY = y(candle.openValue);
            const closeY = y(candle.closeValue);
            const bodyY = Math.min(openY, closeY);
            const bodyHeight = Math.max(Math.abs(closeY - openY), 1);
            const direction = candle.closeValue >= candle.openValue ? "up" : "down";
            const label = `${dateLabel(candle.trade_date)} · Open ${formatCurrency(
              candle.openValue,
            )} · High ${formatCurrency(candle.highValue)} · Low ${formatCurrency(
              candle.lowValue,
            )} · Close ${formatCurrency(candle.closeValue)}`;
            return (
              <g
                className={`candle candle-${direction}`}
                key={`${candle.trade_date}-${candle.instrument_key}`}
              >
                <line
                  className="candle-wick"
                  x1={center}
                  x2={center}
                  y1={y(candle.highValue)}
                  y2={y(candle.lowValue)}
                />
                <rect
                  className="candle-body"
                  x={center - bodyWidth / 2}
                  y={bodyY}
                  width={bodyWidth}
                  height={bodyHeight}
                  rx="1"
                />
                <rect
                  className="candle-hit-area"
                  x={center - Math.max(step, 20) / 2}
                  y={PLOT_TOP}
                  width={Math.max(step, 20)}
                  height={plotHeight}
                  tabIndex={0}
                  aria-label={label}
                >
                  <title>{label}</title>
                </rect>
              </g>
            );
          })}
          {candles.map((candle, index) =>
            index === 0 || index === candles.length - 1 || index % 3 === 0 ? (
              <text
                className="candle-axis-label"
                key={`date-${candle.trade_date}`}
                x={PLOT_LEFT + step * (index + 0.5)}
                y={HEIGHT - 5}
                textAnchor="middle"
              >
                {dateLabel(candle.trade_date)}
              </text>
            ) : null,
          )}
        </svg>
      </div>
    </section>
  );
}
