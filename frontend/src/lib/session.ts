import type { DailyBar, SimulationSession } from "../api/types";
import { formatPercent } from "./format";

export function instrumentDailyReturn(
  session: SimulationSession,
  instrumentKey: string,
): number | null {
  const rawValue = session.daily_returns?.[instrumentKey];
  if (rawValue == null) return null;
  const value = Number(rawValue);
  return Number.isFinite(value) ? value : null;
}

export function sortInstrumentsByDailyReturn(
  session: SimulationSession,
): SimulationSession["instruments"] {
  return [...session.instruments].sort((first, second) => {
    const firstReturn = instrumentDailyReturn(session, first.instrument_key);
    const secondReturn = instrumentDailyReturn(session, second.instrument_key);
    if (firstReturn === null) return secondReturn === null ? first.symbol.localeCompare(second.symbol) : 1;
    if (secondReturn === null) return -1;
    return secondReturn - firstReturn || first.symbol.localeCompare(second.symbol);
  });
}

export function dailyReturnClass(value: number | null): string {
  if (value === null || value === 0) return "";
  return value > 0 ? "ticker-return-positive" : "ticker-return-negative";
}

export function dailyReturnLabel(value: number | null): string {
  if (value === null) return "—";
  const formatted = formatPercent(value);
  return value > 0 ? `+${formatted}` : formatted;
}

export function recentMarketBars(bars: DailyBar[]): DailyBar[] {
  const lastDate = bars.at(-1)?.trade_date;
  if (!lastDate) return [];
  const earliestDate = new Date(`${lastDate}T00:00:00Z`);
  earliestDate.setUTCDate(earliestDate.getUTCDate() - 29);
  const cutoff = earliestDate.toISOString().slice(0, 10);
  return bars.filter((bar) => bar.trade_date >= cutoff);
}
