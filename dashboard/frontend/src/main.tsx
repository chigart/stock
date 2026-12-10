import React from "react";
import ReactDOM from "react-dom/client";
import { BrowserRouter } from "react-router-dom";
import { App } from "./App";
import { DashboardProvider } from "./dashboard-context";
import "./styles.css";

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <DashboardProvider>
      <BrowserRouter>
        <App />
      </BrowserRouter>
    </DashboardProvider>
  </React.StrictMode>,
);
