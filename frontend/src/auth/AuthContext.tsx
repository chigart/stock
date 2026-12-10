import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useState,
  type ReactNode,
} from "react";
import { api, ApiError, TOKEN_KEY } from "../api/client";
import type { User } from "../api/types";

interface AuthState {
  user: User | null;
  token: string | null;
  loading: boolean;
  authMessage: string | null;
  login: (email: string, password: string) => Promise<void>;
  register: (email: string, password: string) => Promise<User>;
  logout: () => Promise<void>;
}

const AuthContext = createContext<AuthState | null>(null);

export function AuthProvider({ children }: { children: ReactNode }) {
  const [token, setToken] = useState<string | null>(() =>
    sessionStorage.getItem(TOKEN_KEY),
  );
  const [user, setUser] = useState<User | null>(null);
  const [loading, setLoading] = useState(Boolean(token));
  const [authMessage, setAuthMessage] = useState<string | null>(null);

  const clearAuth = useCallback((message: string | null) => {
    sessionStorage.removeItem(TOKEN_KEY);
    setToken(null);
    setUser(null);
    setLoading(false);
    setAuthMessage(message);
  }, []);

  useEffect(() => {
    if (!token) {
      setLoading(false);
      return;
    }
    let active = true;
    setLoading(true);
    api
      .me(token)
      .then((currentUser) => {
        if (!active) return;
        setUser(currentUser);
        setAuthMessage(null);
      })
      .catch((error: unknown) => {
        if (!active) return;
        if (error instanceof ApiError && error.status === 401) {
          clearAuth("Your session expired. Please sign in again.");
          return;
        }
        setAuthMessage(
          error instanceof Error ? error.message : "Could not restore your session.",
        );
      })
      .finally(() => {
        if (active) setLoading(false);
      });
    return () => {
      active = false;
    };
  }, [clearAuth, token]);

  useEffect(() => {
    const handleUnauthorized = () =>
      clearAuth("Your session expired. Please sign in again.");
    window.addEventListener("market-replay:unauthorized", handleUnauthorized);
    return () =>
      window.removeEventListener("market-replay:unauthorized", handleUnauthorized);
  }, [clearAuth]);

  const login = useCallback(async (email: string, password: string) => {
    const response = await api.login(email, password);
    sessionStorage.setItem(TOKEN_KEY, response.access_token);
    setToken(response.access_token);
    setLoading(true);
    try {
      const currentUser = await api.me(response.access_token);
      setUser(currentUser);
      setAuthMessage(null);
    } catch (error) {
      clearAuth(null);
      throw error;
    } finally {
      setLoading(false);
    }
  }, [clearAuth]);

  const register = useCallback(
    (email: string, password: string) => api.register(email, password),
    [],
  );

  const logout = useCallback(async () => {
    const activeToken = token;
    clearAuth(null);
    if (!activeToken) return;
    try {
      await api.logout(activeToken);
    } catch (error) {
      const detail =
        error instanceof Error ? error.message : "The API could not revoke the token.";
      setAuthMessage(`Signed out locally, but server token revocation failed: ${detail}`);
    }
  }, [clearAuth, token]);

  const value = useMemo(
    () => ({ user, token, loading, authMessage, login, register, logout }),
    [user, token, loading, authMessage, login, register, logout],
  );
  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth(): AuthState {
  const value = useContext(AuthContext);
  if (!value) throw new Error("useAuth must be used within AuthProvider");
  return value;
}
