import { Link, NavLink, Outlet, useNavigate } from "react-router-dom";
import { useAuth } from "../auth/AuthContext";

export function AppLayout() {
  const { user, logout, authMessage } = useAuth();
  const navigate = useNavigate();

  async function handleLogout() {
    await logout();
    navigate("/login", { replace: true });
  }

  return (
    <div className="app-shell">
      <header className="topbar">
        <Link className="brand" to="/">
          <span className="brand-mark">MR</span>
          <span>Market Replay</span>
        </Link>
        <nav aria-label="Main navigation">
          <NavLink to="/">Overview</NavLink>
          <Link className="button button-small" to="/sessions/new">
            New simulation
          </Link>
        </nav>
        <div className="account-menu">
          <span>{user?.email}</span>
          <button className="button button-quiet button-small" onClick={handleLogout}>
            Sign out
          </button>
        </div>
      </header>
      <main className="page-container">
        {authMessage && <div className="notice notice-error">{authMessage}</div>}
        <Outlet />
      </main>
      <footer className="site-footer">
        Historical simulations use observed bars only. Market and portfolio values
        come from the simulation API.
      </footer>
    </div>
  );
}
