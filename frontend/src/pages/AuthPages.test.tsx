import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { LoginPage } from "./AuthPages";

const mocks = vi.hoisted(() => ({ login: vi.fn() }));

vi.mock("../auth/AuthContext", () => ({
  useAuth: () => ({ login: mocks.login, authMessage: null }),
}));

describe("LoginPage", () => {
  beforeEach(() => {
    mocks.login.mockReset();
  });

  it("submits credentials and navigates to the workspace", async () => {
    mocks.login.mockResolvedValue(undefined);
    render(
      <MemoryRouter initialEntries={["/login"]}>
        <Routes>
          <Route path="/login" element={<LoginPage />} />
          <Route path="/" element={<h1>Overview</h1>} />
        </Routes>
      </MemoryRouter>,
    );

    fireEvent.change(screen.getByLabelText("Email"), {
      target: { value: "trader@example.test" },
    });
    fireEvent.change(screen.getByLabelText("Password"), {
      target: { value: "a-long-test-password" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Sign in" }));

    await waitFor(() => expect(mocks.login).toHaveBeenCalledWith(
      "trader@example.test",
      "a-long-test-password",
    ));
    expect(await screen.findByRole("heading", { name: "Overview" })).toBeVisible();
  });

  it("shows a clear error when authentication fails", async () => {
    mocks.login.mockRejectedValue(new Error("Invalid credentials"));
    render(
      <MemoryRouter>
        <LoginPage />
      </MemoryRouter>,
    );
    fireEvent.change(screen.getByLabelText("Email"), {
      target: { value: "trader@example.test" },
    });
    fireEvent.change(screen.getByLabelText("Password"), {
      target: { value: "wrong-password" },
    });
    fireEvent.click(screen.getByRole("button", { name: "Sign in" }));

    expect(await screen.findByRole("alert")).toHaveTextContent("Invalid credentials");
  });
});
