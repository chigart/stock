import { render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { AuthProvider, useAuth } from "./AuthContext";
import { TOKEN_KEY } from "../api/client";

function SessionStatus() {
  const { user, loading } = useAuth();
  if (loading) return <p>Loading</p>;
  return <p>{user?.email ?? "Signed out"}</p>;
}

describe("AuthProvider", () => {
  beforeEach(() => {
    sessionStorage.clear();
    vi.restoreAllMocks();
  });

  it("restores a token from sessionStorage after a page reload", async () => {
    sessionStorage.setItem(TOKEN_KEY, "persisted-token");
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        new Response(
          JSON.stringify({
            id: "user-1",
            email: "trader@example.test",
            created_at: "2025-01-01T00:00:00Z",
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        ),
      ),
    );

    render(
      <AuthProvider>
        <SessionStatus />
      </AuthProvider>,
    );

    expect(await screen.findByText("trader@example.test")).toBeVisible();
    expect(sessionStorage.getItem(TOKEN_KEY)).toBe("persisted-token");
    const [url, options] = vi.mocked(fetch).mock.calls[0] ?? [];
    expect(url).toContain("/api/v1/auth/me");
    expect(new Headers(options?.headers).get("Authorization")).toBe(
      "Bearer persisted-token",
    );
  });
});
