import { cleanup, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { DashboardPage } from "./DashboardPage";
import { clearDashboardData, setDashboardData } from "../lib/dashboardCache";

const mocks = vi.hoisted(() => ({
  api: {
    portfolios: vi.fn(),
    sessions: vi.fn(),
    quickStartOptions: vi.fn(),
  },
}));

vi.mock("../api/client", () => ({ api: mocks.api }));
vi.mock("../auth/AuthContext", () => ({
  useAuth: () => ({
    token: "test-token",
    user: { id: "user-1" },
  }),
}));

function portfolio(name: string) {
  return {
    id: name,
    name,
    starting_cash: "100000",
    cash: "100000",
    market_value: "0",
    equity: "100000",
    realized_pnl: "0",
    unrealized_pnl: "0",
    holdings: [],
    instruments: [],
    simulation_available: true,
    created_at: "2020-01-01T00:00:00Z",
  };
}

function quickStartOptions() {
  return {
    dataset_version: "test-version",
    default_preset_id: "market-era",
    presets: [
      {
        id: "market-era",
        title: "Market era",
        description: "A historical challenge",
        start_date: "2020-01-01",
        end_date: "2020-01-02",
        instrument_count: 1,
      },
    ],
  };
}

function renderDashboard() {
  return render(
    <MemoryRouter>
      <DashboardPage />
    </MemoryRouter>,
  );
}

describe("DashboardPage cache", () => {
  beforeEach(() => {
    vi.resetAllMocks();
    clearDashboardData();
  });

  afterEach(() => {
    cleanup();
  });

  it("shows cached lobby state immediately and refreshes it in the background", async () => {
    setDashboardData("user-1", {
      portfolios: [portfolio("Cached portfolio")],
      sessions: [],
      options: quickStartOptions(),
    });
    let resolvePortfolios!: (value: ReturnType<typeof portfolio>[]) => void;
    mocks.api.portfolios.mockReturnValue(
      new Promise((resolve) => {
        resolvePortfolios = resolve;
      }),
    );
    mocks.api.sessions.mockResolvedValue({ items: [] });
    mocks.api.quickStartOptions.mockResolvedValue(quickStartOptions());

    renderDashboard();

    expect(screen.getByRole("option", { name: /Cached portfolio/ })).toBeVisible();
    expect(screen.queryByRole("status")).not.toBeInTheDocument();
    expect(mocks.api.portfolios).toHaveBeenCalledOnce();
    expect(mocks.api.sessions).toHaveBeenCalledOnce();
    expect(mocks.api.quickStartOptions).toHaveBeenCalledOnce();

    resolvePortfolios([portfolio("Fresh portfolio")]);
    expect(
      await screen.findByRole("option", { name: /Fresh portfolio/ }),
    ).toBeVisible();
    await waitFor(() => {
      expect(
        screen.getByRole("option", { name: /Fresh portfolio/ }),
      ).toBeVisible();
    });
  });

  it("keeps cached lobby data visible when background refresh fails", async () => {
    setDashboardData("user-1", {
      portfolios: [portfolio("Cached portfolio")],
      sessions: [],
      options: quickStartOptions(),
    });
    mocks.api.portfolios.mockRejectedValue(new Error("API unavailable"));
    mocks.api.sessions.mockResolvedValue({ items: [] });
    mocks.api.quickStartOptions.mockRejectedValue(new Error("Options unavailable"));

    renderDashboard();

    expect(screen.getByRole("option", { name: /Cached portfolio/ })).toBeVisible();
    expect(await screen.findAllByRole("alert")).toHaveLength(2);
    expect(screen.getByRole("option", { name: /Cached portfolio/ })).toBeVisible();
  });
});
