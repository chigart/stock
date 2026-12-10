import { lazy, Suspense, type ReactNode } from "react";
import { Navigate, Route, Routes } from "react-router-dom";
import { useAuth } from "./auth/AuthContext";
import { AppLayout } from "./components/AppLayout";
import { ProtectedRoute } from "./components/ProtectedRoute";
import { LoadingMessage } from "./components/StatusMessage";

const DashboardPage = lazy(() =>
  import("./pages/DashboardPage").then((module) => ({ default: module.DashboardPage })),
);
const LoginPage = lazy(() =>
  import("./pages/AuthPages").then((module) => ({ default: module.LoginPage })),
);
const RegisterPage = lazy(() =>
  import("./pages/AuthPages").then((module) => ({ default: module.RegisterPage })),
);
const NewSessionPage = lazy(() =>
  import("./pages/NewSessionPage").then((module) => ({ default: module.NewSessionPage })),
);
const PortfolioPage = lazy(() =>
  import("./pages/PortfolioPage").then((module) => ({ default: module.PortfolioPage })),
);
const SessionPage = lazy(() =>
  import("./pages/SessionPage").then((module) => ({ default: module.SessionPage })),
);

function PublicRoute({ children }: { children: ReactNode }) {
  const { user, loading } = useAuth();
  if (loading) return <LoadingMessage label="Restoring your session…" />;
  return user ? <Navigate to="/" replace /> : children;
}

function NotFoundPage() {
  return (
    <section className="panel data-panel">
      <p className="eyebrow">404</p>
      <h1>Page not found</h1>
      <p className="muted">The page may have moved or the link may be incorrect.</p>
    </section>
  );
}

export function App() {
  return (
    <Suspense fallback={<LoadingMessage />}>
      <Routes>
        <Route
          path="/login"
          element={
            <PublicRoute>
              <LoginPage />
            </PublicRoute>
          }
        />
        <Route
          path="/register"
          element={
            <PublicRoute>
              <RegisterPage />
            </PublicRoute>
          }
        />
        <Route element={<ProtectedRoute />}>
          <Route element={<AppLayout />}>
            <Route index element={<DashboardPage />} />
            <Route path="portfolios/:portfolioId" element={<PortfolioPage />} />
            <Route path="sessions/new" element={<NewSessionPage />} />
            <Route path="sessions/:sessionId" element={<SessionPage />} />
          </Route>
        </Route>
        <Route path="*" element={<NotFoundPage />} />
      </Routes>
    </Suspense>
  );
}
