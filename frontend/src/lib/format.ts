import type { Instrument } from "../api/types";

export function formatCurrency(value: string | number | null): string {
  if (value === null) return "—";
  const amount = typeof value === "number" ? value : Number(value);
  if (!Number.isFinite(amount)) return "—";
  return new Intl.NumberFormat(undefined, {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 2,
  }).format(amount);
}

export function formatPercent(value: string | number | null): string {
  if (value === null) return "—";
  const amount = typeof value === "number" ? value : Number(value);
  if (!Number.isFinite(amount)) return "—";
  return `${(amount * 100).toFixed(2)}%`;
}

export function formatDate(value: string | null): string {
  if (!value) return "Not started";
  return new Intl.DateTimeFormat(undefined, {
    year: "numeric",
    month: "short",
    day: "numeric",
    timeZone: "UTC",
  }).format(new Date(`${value.slice(0, 10)}T00:00:00Z`));
}

export function instrumentSymbol(
  instruments: Instrument[],
  instrumentKey: string,
): string {
  return (
    instruments.find((instrument) => instrument.instrument_key === instrumentKey)
      ?.symbol ?? "Unknown stock"
  );
}

export function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : "The request could not be completed.";
}
