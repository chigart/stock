import { useMemo, useState } from "react";
import { dashboardApi } from "../api";
import { StatusPill } from "../components/StatusPill";
import { useDashboard } from "../dashboard-context";

const channelOptions = ["trades", "quotes", "bars"] as const;

export function IngestionPage() {
  const { ingestion, overview, runs, refresh } = useDashboard();
  const [mode, setMode] = useState<"live" | "test">("live");
  const [symbols, setSymbols] = useState("AAPL,MSFT,NVDA");
  const [channels, setChannels] = useState<string[]>([...channelOptions]);
  const [busy, setBusy] = useState(false);
  const [feedback, setFeedback] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const streamStatus = useMemo(
    () => runs.find((run) => run.state === "running" || run.state === "queued"),
    [runs],
  );
  const metrics = ingestion?.metrics as
    | { status?: string; data?: Record<string, unknown>[]; error?: string }
    | undefined;
  const testStream = ingestion?.test_stream as
    | {
        status?: string;
        error?: string;
        label?: string;
        data_classification?: string;
        data?: Record<string, unknown>[];
      }
    | undefined;
  const streamConfig = ingestion?.stream_config as
    | {
        mode?: string;
        symbols?: string | string[];
        channels?: string | string[];
        pipeline_state?: string;
      }
    | undefined;

  function toggleChannel(channel: string) {
    setChannels((current) =>
      current.includes(channel)
        ? current.filter((value) => value !== channel)
        : [...current, channel],
    );
  }

  async function startPipeline() {
    setBusy(true);
    setFeedback(null);
    setError(null);
    try {
      const request =
        mode === "test"
          ? { stream_mode: "test", symbols: ["FAKEPACA"], channels }
          : {
              stream_mode: "live",
              symbols: symbols.split(",").map((value) => value.trim()).filter(Boolean),
              channels,
            };
      const result = await dashboardApi.startStreaming(request);
      const run = result.dag_run_id ?? result.run_id ?? "new run";
      setFeedback(`Market streaming pipeline started (${mode}): ${String(run)}`);
      await refresh();
    } catch (reason) {
      setError(reason instanceof Error ? reason.message : "Could not start pipeline");
    } finally {
      setBusy(false);
    }
  }

  const testEvents = testStream?.data ?? [];
  const ingestionTarget = overview?.targets.ingestion;

  return (
    <section>
      <div className="page-heading">
        <div>
          <p className="eyebrow">Alpaca -&gt; Kafka</p>
          <h1>Ingestion</h1>
          <p className="muted">
            Both live market data and Alpaca's simulated test stream are supported at any time.
          </p>
        </div>
        <StatusPill
          status={
            streamStatus
              ? `pipeline ${streamStatus.state}`
              : ingestionTarget === "1"
                ? "metrics connected"
                : "not running"
          }
        />
      </div>

      <section className="config-strip" aria-label="Current Alpaca stream configuration">
        <div><span>Pipeline</span><strong>{streamConfig?.pipeline_state ?? "unknown"}</strong></div>
        <div><span>Mode</span><strong>{streamConfig?.mode ?? "unavailable"}</strong></div>
        <div><span>Configured symbols</span><strong>{formatList(streamConfig?.symbols)}</strong></div>
        <div><span>Channels</span><strong>{formatList(streamConfig?.channels)}</strong></div>
      </section>

      <section className="panel">
        <div className="section-heading">
          <div>
            <p className="eyebrow">Supported stream modes</p>
            <h2>Start market streaming</h2>
          </div>
          <span className="fine-print">Starts the existing Airflow pipeline (Alpaca + Spark).</span>
        </div>
        <div className="control-grid">
          <label>
            Alpaca stream
            <select
              aria-label="Alpaca stream"
              onChange={(event) => setMode(event.target.value as "live" | "test")}
              value={mode}
            >
              <option value="live">Live market data</option>
              <option value="test">FAKEPACA test stream</option>
            </select>
          </label>
          <label>
            Live symbols
            <input
              aria-label="Live symbols"
              disabled={mode === "test"}
              onChange={(event) => setSymbols(event.target.value)}
              value={mode === "test" ? "FAKEPACA" : symbols}
            />
          </label>
          <fieldset>
            <legend>Channels</legend>
            {channelOptions.map((channel) => (
              <label className="check-label" key={channel}>
                <input
                  checked={channels.includes(channel)}
                  onChange={() => toggleChannel(channel)}
                  type="checkbox"
                />
                {channel}
              </label>
            ))}
          </fieldset>
          <button
            className="button button-primary"
            disabled={busy || (mode === "live" && !symbols.trim()) || channels.length === 0}
            onClick={() => void startPipeline()}
          >
            {busy ? "Starting..." : `Start ${mode === "test" ? "test" : "live"} pipeline`}
          </button>
        </div>
        {mode === "test" && (
          <div className="notice notice-info">
            Test events are synthetic FAKEPACA messages. They are retained in
            <code> market.raw.alpaca</code> only and never enter canonical topics or processed tables.
          </div>
        )}
        {feedback && <div className="notice notice-success" role="status">{feedback}</div>}
        {error && <div className="notice notice-error">{error}</div>}
      </section>

      <section className="panel panel-spaced">
        <div className="section-heading">
          <div>
            <p className="eyebrow">Ingestion telemetry</p>
            <h2>Messages, errors and freshness</h2>
          </div>
          <StatusPill status={metrics?.status ?? "unavailable"} />
        </div>
        {metrics?.error && <p className="muted">{metrics.error}</p>}
        <div className="table-scroll">
          <table>
            <thead><tr><th>Metric</th><th>Labels</th><th>Latest value</th></tr></thead>
            <tbody>
              {(metrics?.data ?? []).map((metric, index) => {
                const labels = metric.labels as Record<string, string> | undefined;
                return (
                  <tr key={`${String(labels?.__name__)}-${index}`}>
                    <td className="mono">{labels?.__name__ ?? "Prometheus metric"}</td>
                    <td className="mono">{JSON.stringify(labels ?? {})}</td>
                    <td>{String(metric.value ?? "-")}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
          {metrics?.status === "available" && !metrics.data?.length && (
            <p className="empty-state">No ingestion metrics have been scraped yet.</p>
          )}
        </div>
      </section>

      <section className="panel panel-spaced test-panel">
        <div className="section-heading">
          <div>
            <p className="eyebrow">Simulated data | raw topic</p>
            <h2>{testStream?.label ?? "Alpaca FAKEPACA test stream"}</h2>
          </div>
          <StatusPill status={testStream?.status ?? "unavailable"} />
        </div>
        <p className="muted">
          {testStream?.data_classification ??
            "Simulated, raw-only; not processed market data."}
        </p>
        {testStream?.error && <p className="notice notice-warning">{testStream.error}</p>}
        {testEvents.length === 0 ? (
          <p className="empty-state">
            No test-stream events found in the bounded raw-topic sample. Start test mode to see
            FAKEPACA events here.
          </p>
        ) : (
          <div className="table-scroll">
            <table>
              <thead><tr><th>Received</th><th>Provider event</th><th>Symbol</th><th>Type</th><th>Mode</th></tr></thead>
              <tbody>
                {testEvents.map((event, index) => (
                  <tr key={`${String(event.received_at)}-${index}`}>
                    <td className="mono">{String(event.received_at)}</td>
                    <td className="mono">{String(event.provider_event_time)}</td>
                    <td><strong>{String(event.symbol)}</strong></td>
                    <td>{String(event.message_type)}</td>
                    <td><span className="raw-only">RAW ONLY</span></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </section>
  );
}

function formatList(value: string | string[] | undefined): string {
  if (Array.isArray(value)) return value.join(", ") || "none";
  return value?.replaceAll(",", ", ") || "unavailable";
}
