import { describe, expect, it } from "vitest";
import type { DailyBar } from "../api/types";
import { recentMarketBars } from "./session";

function bar(trade_date: string): DailyBar {
  return {
    trade_date,
    instrument_key: "key-a",
    open: "10",
    high: "12",
    low: "9",
    close: "11",
    volume: "100",
  };
}

describe("recentMarketBars", () => {
  it("keeps the most recent 30 calendar days and includes the cutoff", () => {
    const history = [
      bar("2025-01-15"),
      bar("2025-01-16"),
      bar("2025-01-31"),
      bar("2025-02-08"),
      bar("2025-02-14"),
    ];

    expect(recentMarketBars(history).map((item) => item.trade_date)).toEqual([
      "2025-01-16",
      "2025-01-31",
      "2025-02-08",
      "2025-02-14",
    ]);
  });
});
