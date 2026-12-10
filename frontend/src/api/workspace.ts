import type { components } from "./generated";
import { apiBase } from "./client";
import {
  ApiFailure,
  createHitlWorkspaceClient,
  requestId,
} from "../shared-hitl/workspaceClient";

export type Schema = components["schemas"];
export { ApiFailure, requestId };

export const mfiWorkspaceClient = createHitlWorkspaceClient<Schema>({
  apiBase,
  sessionsBasePath: "/api/v1/mfi/sessions",
});

export const sessionPath = mfiWorkspaceClient.sessionPath;
export const artifactUrl = mfiWorkspaceClient.artifactUrl;
export const exportDownloadUrl = mfiWorkspaceClient.exportDownloadUrl;
export const read = mfiWorkspaceClient.read;
export const submitDraft = mfiWorkspaceClient.submitDraft;
export const findDraftOperation = mfiWorkspaceClient.findDraftOperation;
export const command = mfiWorkspaceClient.command;
export const loadWorkspaceSnapshot = mfiWorkspaceClient.loadWorkspaceSnapshot;

export async function upload(file: File): Promise<Schema["ValidationPreview"]> {
  const data = new FormData();
  data.append("file", file);
  data.append("request_id", requestId());
  return mfiWorkspaceClient.decode<Schema["ValidationPreview"]>(
    await fetch(apiBase + "/api/v1/mfi/validate-csv", {
      method: "POST",
      body: data,
      // Uploading up to 10 MiB and validating the complete assessment can take
      // longer than a normal API read, especially on a busy local machine.
      signal: AbortSignal.timeout(120000),
    }),
  );
}
