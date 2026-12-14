import { afterEach, describe, expect, it, vi } from "vitest";
import { api, ApiError, request } from "./client";

afterEach(() => {
  vi.restoreAllMocks();
});

describe("API request handling", () => {
  it("loads every market-data page in chronological order", async () => {
    const makeBar = (trade_date: string) => ({
      trade_date,
      instrument_key: "key-a",
      open: "10",
      high: "11",
      low: "9",
      close: "10",
      volume: "100",
    });
    const pages = new Map([
      [
        0,
        {
          items: [makeBar("2025-01-01"), makeBar("2025-01-02")],
          limit: 1000,
          offset: 0,
          total: 1001,
        },
      ],
      [
        1000,
        {
          items: [makeBar("2025-01-03")],
          limit: 1000,
          offset: 1000,
          total: 1001,
        },
      ],
    ]);
    const fetchMock = vi.fn((input: RequestInfo | URL) => {
      const url = new URL(String(input), "http://localhost");
      const offset = Number(url.searchParams.get("offset") ?? 0);
      return Promise.resolve(
        new Response(JSON.stringify(pages.get(offset)), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        }),
      );
    });
    vi.stubGlobal("fetch", fetchMock);

    const history = await api.allMarketData("session-1", "key-a", "token");

    expect(history.map((bar) => bar.trade_date)).toEqual([
      "2025-01-01",
      "2025-01-02",
      "2025-01-03",
    ]);
    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(
      fetchMock.mock.calls.map(([input]) => {
        const url = new URL(String(input), "http://localhost");
        return [url.searchParams.get("limit"), url.searchParams.get("offset")];
      }),
    ).toEqual([
      ["1000", "0"],
      ["1000", "1000"],
    ]);
  });

  it("preserves the API error code and message", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        new Response(
          JSON.stringify({
            error: { code: "invalid_simulation", message: "Invalid date range" },
          }),
          { status: 422, headers: { "Content-Type": "application/json" } },
        ),
      ),
    );

    await expect(request("/api/v1/sessions")).rejects.toMatchObject({
      message: "Invalid date range",
      status: 422,
      code: "invalid_simulation",
    });
  });

  it("reports network failures instead of returning an empty result", async () => {
    vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new TypeError("offline")));
    await expect(request("/api/v1/portfolios")).rejects.toEqual(
      expect.objectContaining({
        message: "Could not connect to the API: offline",
        status: 0,
        code: "network_error",
      }),
    );
  });

  it("announces expired bearer tokens when the API returns 401", async () => {
    const listener = vi.fn();
    window.addEventListener("market-replay:unauthorized", listener);
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        new Response(
          JSON.stringify({
            error: { code: "invalid_token", message: "Token expired" },
          }),
          { status: 401, headers: { "Content-Type": "application/json" } },
        ),
      ),
    );

    await expect(request("/api/v1/auth/me", {}, "expired")).rejects.toBeInstanceOf(
      ApiError,
    );
    expect(listener).toHaveBeenCalledOnce();
    window.removeEventListener("market-replay:unauthorized", listener);
  });
});
