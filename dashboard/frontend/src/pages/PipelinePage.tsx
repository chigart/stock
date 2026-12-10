import { useState } from "react";
import { dashboardApi } from "../api";
import { StatusPill } from "../components/StatusPill";
import { useDashboard } from "../dashboard-context";

const DAG_OPTIONS = [
  ["market_streaming_pipeline", "Market streaming (Alpaca + Spark)"],
  ["historical_batch_pipeline", "Historical batch"],
] as const;

export function PipelinePage() {
  const { runs, refreshRuns, refresh } = useDashboard();
  const [dagId, setDagId] = useState<(typeof DAG_OPTIONS)[number][0]>(
    "market_streaming_pipeline",
  );
  const [streamMode, setStreamMode] = useState<"live" | "test">("live");
  const [tasks, setTasks] = useState<Record<string, unknown>[] | null>(null);
  const [actionMessage, setActionMessage] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  async function triggerSelectedDag() {
    setBusy(true);
    setError(null);
    setActionMessage(null);
    try {
      const payload =
        dagId === "market_streaming_pipeline"
          ? streamMode === "test"
            ? { stream_mode: "test", symbols: ["FAKEPACA"] }
            : { stream_mode: "live" }
          : {};
      const result = await dashboardApi.trigger(dagId, payload);
      setActionMessage(
        `Triggered ${dagId}: ${String(result.dag_run_id ?? result.run_id ?? "run accepted")}`,
      );
      await refresh();
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Could not trigger DAG");
    } finally {
      setBusy(false);
    }
  }

  async function stopRun(runId: string) {
    setBusy(true);
    setError(null);
    try {
      await dashboardApi.stopStreaming(runId);
      setActionMessage(`Stop requested for ${runId}`);
      await refresh();
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Could not stop DAG run");
    } finally {
      setBusy(false);
    }
  }

  async function showTasks(runId: string) {
    setError(null);
    setTasks(null);
    try {
      const response = await dashboardApi.tasks("market_streaming_pipeline", runId);
      setTasks(response.tasks);
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Could not load task statuses");
    }
  }

  return (
    <section>
      <div className="page-heading">
        <div>
          <p className="eyebrow">Airflow orchestration</p>
          <h1>Pipeline operations</h1>
          <p className="muted">
            Only allowlisted DAGs can be triggered. Stop applies to an active market streaming run.
          </p>
        </div>
        <a className="button button-quiet" href="http://localhost:8080" target="_blank" rel="noreferrer">
          Open Airflow
        </a>
      </div>

      <section className="panel">
        <div className="section-heading">
          <div>
            <p className="eyebrow">Allowlisted operation</p>
            <h2>Trigger a DAG run</h2>
          </div>
        </div>
        <div className="control-grid trigger-grid">
          <label>
            DAG
            <select value={dagId} onChange={(event) => setDagId(event.target.value as typeof dagId)}>
              {DAG_OPTIONS.map(([value, label]) => <option key={value} value={value}>{label}</option>)}
            </select>
          </label>
          {dagId === "market_streaming_pipeline" && (
            <label>
              Alpaca mode
              <select
                value={streamMode}
                onChange={(event) => setStreamMode(event.target.value as "live" | "test")}
              >
                <option value="live">Live</option>
                <option value="test">FAKEPACA test</option>
              </select>
            </label>
          )}
          <button className="button button-primary" disabled={busy} onClick={() => void triggerSelectedDag()}>
            {busy ? "Submitting..." : "Trigger run"}
          </button>
        </div>
        {actionMessage && <div className="notice notice-success" role="status">{actionMessage}</div>}
        {error && <div className="notice notice-error">{error}</div>}
      </section>

      <section className="panel panel-spaced">
        <div className="section-heading">
          <div>
            <p className="eyebrow">Recent execution history</p>
            <h2>Market streaming runs</h2>
          </div>
          <button className="button button-quiet" onClick={() => void refreshRuns()}>Reload runs</button>
        </div>
        {runs.length === 0 ? (
          <p className="empty-state">No market streaming runs are available.</p>
        ) : (
          <div className="table-scroll">
            <table>
              <thead><tr><th>Run ID</th><th>State</th><th>Started</th><th>Mode</th><th>Actions</th></tr></thead>
              <tbody>
                {runs.map((run, index) => {
                  const runId = String(run.dag_run_id ?? run.run_id ?? `run-${index}`);
                  const conf = run.conf ?? {};
                  const mode = conf.stream_mode === "test" ? "FAKEPACA test" : "Live";
                  return (
                    <tr key={runId}>
                      <td className="mono">{runId}</td>
                      <td><StatusPill status={String(run.state ?? "unknown")} /></td>
                      <td>{run.start_date ? new Date(run.start_date).toLocaleString() : "-"}</td>
                      <td>{mode}</td>
                      <td className="table-actions">
                        <button className="text-button" onClick={() => void showTasks(runId)}>Tasks</button>
                        {(run.state === "running" || run.state === "queued") && (
                          <button
                            className="text-button danger-text"
                            disabled={busy}
                            onClick={() => void stopRun(runId)}
                          >
                            Stop
                          </button>
                        )}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
        {tasks && (
          <div className="task-list">
            <h3>Task instances</h3>
            {tasks.length === 0
              ? <p className="muted">No task status records returned.</p>
              : tasks.map((task, index) => (
                  <div className="task-row" key={`${String(task.task_id)}-${index}`}>
                    <span>{String(task.task_id ?? "Task")}</span>
                    <StatusPill status={String(task.state ?? "unknown")} />
                    <small>{task.start_date ? new Date(String(task.start_date)).toLocaleString() : "-"}</small>
                  </div>
                ))}
          </div>
        )}
      </section>
    </section>
  );
}
