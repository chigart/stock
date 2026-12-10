import { cleanup, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MemoryRouter } from "react-router-dom";
import { App } from "./App";
import { DashboardProvider } from "./dashboard-context";

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe("data engineering dashboard", () => {
  it("shows FAKEPACA events as raw-only while retaining live mode", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const path = String(input);
        const payload = path.includes("/overview")
          ? {
              generated_at: "2026-12-10T01:00:00Z",
              integrations: {
                market_clock: {
                  status: "available",
                  data: { is_open: false, next_open: "2026-12-10T14:30:00Z" },
                },
              },
              targets: {},
              resources: {},
            }
          : path.includes("/ingestion/status")
            ? {
                metrics: { status: "available", data: [] },
                test_stream: {
                  status: "available",
                  label: "Alpaca FAKEPACA test stream",
                  data_classification: "Simulated, raw-only; not processed market data.",
                  data: [{
                    received_at: "2026-12-10T01:00:00Z",
                    provider_event_time: "2026-12-10T01:00:00Z",
                    symbol: "FAKEPACA",
                    message_type: "trade",
                    stream_mode: "test",
                    raw_only: true,
                  }],
                },
                stream_config: {},
              }
            : path.includes("/market/events")
              ? { events: [], count: 0 }
              : { runs: [] };
        return new Response(JSON.stringify(payload), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      }),
    );

    render(
      <DashboardProvider>
        <MemoryRouter initialEntries={["/ingestion"]}>
          <App />
        </MemoryRouter>
      </DashboardProvider>,
    );

    expect(await screen.findByText("RAW ONLY")).toBeInTheDocument();
    expect(screen.getByText("FAKEPACA")).toBeInTheDocument();
    expect(screen.getByText("Simulated, raw-only; not processed market data.")).toBeInTheDocument();
    expect(screen.getByRole("option", { name: "Live market data" })).toBeInTheDocument();
    expect(screen.getByRole("option", { name: "FAKEPACA test stream" })).toBeInTheDocument();
  });

  it("shows market-open status and keeps the simulator navigation separate", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const path = String(input);
        const payload =
          path.includes("/overview")
            ? {
                generated_at: "2026-12-10T01:00:00Z",
                integrations: {
                  market_clock: {
                    status: "available",
                    data: { is_open: true, next_close: "2026-12-10T21:00:00Z" },
                  },
                },
                targets: {},
                resources: {},
              }
            : path.includes("/ingestion/status")
              ? { metrics: { status: "available", data: [] }, test_stream: { status: "available", data: [] } }
              : path.includes("/market/events")
                ? { events: [], count: 0 }
                : { runs: [] };
        return new Response(JSON.stringify(payload), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      }),
    );

    render(
      <DashboardProvider>
        <MemoryRouter>
          <App />
        </MemoryRouter>
      </DashboardProvider>,
    );

    expect(await screen.findByText("Market open")).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Operations overview" })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Pipeline operations" })).toBeInTheDocument();
    await waitFor(() => expect(screen.queryByText(/Showing stale or partial data/)).toBeNull());
  });
});
