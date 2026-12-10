import { artifactUrl, type Schema } from "../../api/workspace";
import SharedEvidencePanel from "../../shared-hitl/EvidencePanel";

type Props = {
  session: string;
  evidence: Schema["PublicEvidenceManifest"] | null;
  sources: Schema["PublicSourceState"] | null;
  preparation: Schema["AnalyticalPreparation"] | null;
  unitId?: string | null;
  selectedSource: string | null;
  onSource: (id: string) => void;
};

export default function EvidencePanel(props: Props) {
  return <SharedEvidencePanel {...props} artifactUrl={artifactUrl} />;
}
