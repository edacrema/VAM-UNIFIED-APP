import { useEffect, useState } from "react";

export interface LlmCallRecord {
  call_id?: string;
  node?: string;
  operation?: string;
  artifact_id?: string;
  artifact_type?: string;
  correction_attempt?: number;
  status?: string;
  started_at?: string;
  duration_ms?: number | null;
  model?: string;
  failure_code?: string | null;
  json_root_value_count?: number | null;
  json_trailing_character_count?: number | null;
  disposition?: string | null;
}

export interface LlmDiagnosticsData {
  current_call_id?: string | null;
  succeeded_calls?: number;
  recovered_calls?: number;
  failed_calls?: number;
  contract_failed_calls?: number;
  payload_persistence_failures?: number;
  calls?: LlmCallRecord[];
}

function elapsedSeconds(startedAt?: string): number | null {
  if (!startedAt || !startedAt.trim()) return null;
  const parsed = Date.parse(startedAt);
  if (Number.isNaN(parsed)) return null;
  return Math.max(0, (Date.now() - parsed) / 1000);
}

export default function LlmDiagnosticsPanel({
  diagnostics,
  live = false,
}: {
  diagnostics?: LlmDiagnosticsData | null;
  live?: boolean;
}) {
  const [, setTick] = useState(0);
  useEffect(() => {
    if (!live) return;
    const id = setInterval(() => setTick((t) => t + 1), 1000);
    return () => clearInterval(id);
  }, [live]);

  if (!diagnostics || Object.keys(diagnostics).length === 0) return null;
  const calls = Array.isArray(diagnostics.calls) ? diagnostics.calls : [];
  const currentId = diagnostics.current_call_id || "";
  const currentCall = currentId
    ? [...calls].reverse().find((c) => c.call_id === currentId)
    : undefined;
  const failures = calls.filter((c) => c.status === "failed");
  const lastFailure = failures[failures.length - 1];
  const elapsed = currentCall ? elapsedSeconds(currentCall.started_at) : null;

  return (
    <div className="llm-diagnostics" aria-label="LLM call diagnostics">
      {live && currentCall && (
        <div className="notice">
          <strong>Current model operation:</strong>{" "}
          {currentCall.operation || "Model request"} (
          {elapsed !== null ? `${elapsed.toFixed(1)}s` : "in progress"})
        </div>
      )}
      <div className="metrics-row">
        <div className="metric-box">
          <small>Completed calls</small>
          <strong>{diagnostics.succeeded_calls ?? 0}</strong>
        </div>
        <div className="metric-box">
          <small>Recovered JSON calls</small>
          <strong>{diagnostics.recovered_calls ?? 0}</strong>
        </div>
        <div className="metric-box">
          <small>Failed calls</small>
          <strong>{diagnostics.failed_calls ?? 0}</strong>
        </div>
        <div className="metric-box">
          <small>Contract failures</small>
          <strong>{diagnostics.contract_failed_calls ?? 0}</strong>
        </div>
      </div>
      {lastFailure && (
        <p role="alert">
          Model call failed: {lastFailure.failure_code || "llm_call_failed"};
          node={lastFailure.node || "unknown"}; operation=
          {lastFailure.operation || "unknown"}; call_id=
          {lastFailure.call_id || "unknown"}.
        </p>
      )}
      {!live && calls.length > 0 && (
        <div className="data-table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Call</th>
                <th>Node</th>
                <th>Operation</th>
                <th>Artifact</th>
                <th>Status</th>
                <th>Duration (ms)</th>
                <th>Model</th>
                <th>Failure code</th>
                <th>Disposition</th>
              </tr>
            </thead>
            <tbody>
              {calls.map((c, idx) => (
                <tr key={`${c.call_id ?? idx}-${idx}`}>
                  <td>{c.call_id ?? "—"}</td>
                  <td>{c.node ?? "—"}</td>
                  <td>{c.operation ?? "—"}</td>
                  <td>{c.artifact_id || c.artifact_type || "—"}</td>
                  <td>{c.status ?? "—"}</td>
                  <td>{c.duration_ms ?? "—"}</td>
                  <td>{c.model ?? "—"}</td>
                  <td>{c.failure_code || "—"}</td>
                  <td>{c.disposition || "—"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {!live && (diagnostics.payload_persistence_failures ?? 0) > 0 && (
        <div className="warning-box">
          One or more private trace payloads could not be persisted. The report
          result itself is unchanged.
        </div>
      )}
    </div>
  );
}
