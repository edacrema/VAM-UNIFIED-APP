import { apiBase } from "../../api/client";
import {
  artifactUrl,
  read,
  sessionPath,
  type Schema,
} from "../../api/workspace";
import SharedReportPanel from "../../shared-hitl/ReportPanel";

export default function ReportPanel({
  session,
  busy,
  onAction,
}: {
  session: Schema["ReportSession"];
  busy: boolean;
  onAction: (path: string, body: unknown) => Promise<void>;
}) {
  return (
    <SharedReportPanel
      session={session}
      busy={busy}
      onAction={onAction}
      apiBase={apiBase}
      sessionPath={sessionPath}
      artifactUrl={artifactUrl}
      read={read}
    />
  );
}
