export interface FailureDiagnosticOperationLike {
  failure_class?: string | null;
  failure_diagnostic?: {
    category?: string | null;
  } | null;
}

export function modelFailureMessage(
  operation: FailureDiagnosticOperationLike | null | undefined,
): string {
  const diagnostic = operation?.failure_diagnostic;
  const category = diagnostic?.category;
  if (
    category === "authorization" ||
    operation?.failure_class === "model_authorization_failed"
  )
    return "Model access was denied. Ask the application administrator to check the configured credentials before retrying. Your saved work is retained.";
  if (
    category === "model_unavailable" ||
    operation?.failure_class === "model_unavailable"
  )
    return "The configured model is unavailable. Check model access with the application administrator before retrying.";
  if (
    category === "quota" ||
    operation?.failure_class === "model_quota_exceeded"
  )
    return "The model service reached a quota or capacity limit. The operation has stopped. Wait for access to recover before choosing Retry operation; saved work is retained.";
  if (category === "request_rejected")
    return "The model service rejected this request. Ask the application administrator to inspect the recorded diagnosis before retrying.";
  if (category === "timeout" || category === "transport")
    return "The model service did not return a complete result. The remote outcome may be uncertain. Retry operation creates a new attempt; saved work is retained.";
  if (category === "invalid_response")
    return "The model service returned an unreadable response envelope. Retry operation creates a new attempt; saved work is retained.";
  if (
    category === "configuration" ||
    operation?.failure_class === "model_configuration_failed"
  )
    return "The model configuration needs attention. Ask the application administrator to check it and restart the application before retrying.";
  return "";
}
