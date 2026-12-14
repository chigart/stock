import { render } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { DailyBar } from "../api/types";
import { CandlestickChart } from "./CandlestickChart";

const bar: DailyBar = {
  trade_date: "2025-02-14",
  instrument_key: "key-a",
  open: "10",
  high: "12",
  low: "9",
  close: "11",
  volume: "100",
};

describe("CandlestickChart", () => {
  it("uses a full-height hover target with the candle's OHLC details", () => {
    const { container } = render(
      <CandlestickChart title="AAA share price" data={[bar]} />,
    );
    const hitArea = container.querySelector(".candle-hit-area");
    const candleBody = container.querySelector(".candle-body");

    expect(hitArea).toHaveAttribute("tabindex", "0");
    expect(Number(hitArea?.getAttribute("height"))).toBeGreaterThan(
      Number(candleBody?.getAttribute("height")),
    );
    expect(hitArea).toHaveAttribute("aria-label", expect.stringContaining("Open"));
    expect(hitArea?.querySelector("title")).toHaveTextContent("High $12.00");
    expect(hitArea?.querySelector("title")).toHaveTextContent("Low $9.00");
  });
});
