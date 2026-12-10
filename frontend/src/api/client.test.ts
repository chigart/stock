import { afterEach, describe, expect, it, vi } from "vitest";
import { ApiError, request } from "./client";

afterEach(() => {
  vi.restoreAllMocks();
});

describe("API request handling", () => {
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
