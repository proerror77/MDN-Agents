export interface MdnErrorDetails {
  status?: number;
  code: string;
  body?: unknown;
  requestId?: string | null;
  retryable?: boolean;
  cause?: unknown;
}

/**
 * Structured error returned by MdnAgentClient / MdnRuntimeBridgeClient when
 * the MDN-Agents control plane rejects or fails a request.
 */
export class MdnAgentError extends Error {
  readonly status?: number;
  readonly code: string;
  readonly body?: unknown;
  readonly requestId: string | null;
  readonly retryable: boolean;

  constructor(message: string, details: MdnErrorDetails) {
    super(message, details.cause !== undefined ? { cause: details.cause } : undefined);
    this.name = "MdnAgentError";
    this.status = details.status;
    this.code = details.code;
    this.body = details.body;
    this.requestId = details.requestId ?? null;
    this.retryable = details.retryable ?? (details.status !== undefined && details.status >= 500);
  }
}

/**
 * Raised fail-closed when a third-party adapter or Runtime Bridge call violates
 * governance boundaries (missing `mf_rtb_` token, unallowlisted tool, forbidden
 * nested harness execution, or denied policy check).
 */
export class MdnBridgePolicyError extends MdnAgentError {
  readonly toolName?: string;
  readonly reason: string;

  constructor(reason: string, options: { toolName?: string; status?: number; body?: unknown } = {}) {
    super(
      options.toolName
        ? `Bridge policy denied tool '${options.toolName}': ${reason}`
        : `Bridge policy denied: ${reason}`,
      {
        status: options.status ?? 403,
        code: "BRIDGE_POLICY_DENIED",
        body: options.body,
        retryable: false,
      },
    );
    this.name = "MdnBridgePolicyError";
    this.toolName = options.toolName;
    this.reason = reason;
  }
}

/**
 * Raised when SDK inputs fail client-side schema or contract validation before
 * any network call is attempted.
 */
export class MdnValidationError extends MdnAgentError {
  readonly issues: readonly string[];

  constructor(message: string, issues: readonly string[] = []) {
    super(message, {
      status: 400,
      code: "SDK_VALIDATION_ERROR",
      body: { issues },
      retryable: false,
    });
    this.name = "MdnValidationError";
    this.issues = [...issues];
  }
}
