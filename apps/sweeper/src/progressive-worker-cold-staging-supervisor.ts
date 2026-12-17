import { fork, type ChildProcess } from "node:child_process";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import type { ProgressiveReportArchiveIdentity } from "@aerodb/db/progressive-report-reader";

export interface HistoricalStagingProcessRequest {
  kind: "start";
  operation: "cover" | "prepare";
  job: string;
  sequence: number;
  expires: number;
}
export interface HistoricalStagingWireQuery {
  text: string;
  params: unknown[];
}
export interface WorkerReportReadProcessRequest {
  kind: "start";
  operation: "report-read";
  job: string;
  sequence: number;
  expires: number;
  identity: Omit<ProgressiveReportArchiveIdentity, "signal">;
}
export type HistoricalStagingMessage = Record<string, unknown>;

/** Retain a diagnostic SQLSTATE only; messages, queries, URLs and causes stay
 * inside the process/connection that owns them. */
export function historicalStagingSqlState(error: unknown): string | undefined {
  for (let depth = 0; error && typeof error === "object" && depth < 8; depth++) {
    const detail = error as { code?: unknown; cause?: unknown };
    if (typeof detail.code === "string" && /^[0-9A-Z]{5}$/.test(detail.code))
      return detail.code;
    error = detail.cause;
  }
  return undefined;
}

type FailureReason =
  | "spawn"
  | "process"
  | "exit"
  | "transport"
  | "protocol"
  | "deadline"
  | "aborted"
  | "observer"
  | "operation";

function failure(reason: FailureReason, sqlState?: string): Error {
  const message =
    reason === "aborted"
      ? "Historical preparation aborted"
      : reason === "deadline"
        ? "Historical preparation deadline exceeded"
        : "Historical staging process did not confirm coverage";
  return Object.assign(new Error(message), {
    reason,
    ...(sqlState ? { code: sqlState } : {}),
  });
}

/** A process boundary contains V8 fatal OOM; default-pool SQL lives there too.
 * The shared admission slot includes termination and caller-owned SQL drain.
 * The executable, entry, loader and heap limits are installer-owned constants;
 * parent execArgv, credentials, SQL and handles never become child arguments. */
export async function runHistoricalStagingProcess<T>(
  request: HistoricalStagingProcessRequest | WorkerReportReadProcessRequest,
  options: {
    signal?: AbortSignal;
    onPageRead?: () => void;
    execute?: (
      query: HistoricalStagingWireQuery,
      signal: AbortSignal,
    ) => Promise<Record<string, unknown>[]>;
    result: (message: HistoricalStagingMessage) => T;
  },
): Promise<T> {
  if (options.signal?.aborted) throw failure("aborted");
  const label = request.operation === "report-read"
    ? "[sweeper] worker report read process failed"
    : "[sweeper] optional historical staging process failed";
  let child: ChildProcess;
  try {
    child = fork(
      new URL(request.operation === "report-read"
        ? "./progressive-worker-report-read-process.ts"
        : "./progressive-worker-cold-staging-process.ts", import.meta.url),
      [],
      {
        cwd: fileURLToPath(new URL("../", import.meta.url)),
        execPath: process.execPath,
        execArgv: [
          "--max-old-space-size=2048",
          "--max-semi-space-size=16",
          "--stack-size=4096",
          "--import",
          createRequire(import.meta.url).resolve("tsx"),
        ],
        serialization: "advanced",
        // Do not forward native crash output, driver errors or loader output
        // into controller logs. The parent reports a bounded reason below.
        stdio: ["ignore", "ignore", "ignore", "ipc"],
      },
    );
  } catch {
    console.warn(label, {
      operation: request.operation,
      reason: "spawn",
    });
    throw failure("spawn");
  }
  let closed = false;
  const joined = new Promise<void>((resolve) => {
    child.once("close", () => {
      closed = true;
      resolve();
    });
  });
  let timer: ReturnType<typeof setTimeout> | undefined;
  let onAbort: (() => void) | undefined;
  let inFlight: Promise<void> | null = null;
  const lifecycle = new AbortController();
  let settled = false;
  let failed: { reason?: FailureReason; code?: string } | undefined;
  try {
    return await new Promise<T>((resolve, reject) => {
      let lastQueryId = 0;
      const finish = (error?: Error, result?: T) => {
        if (settled) return;
        settled = true;
        if (error) lifecycle.abort(error);
        error ? reject(error) : resolve(result as T);
      };
      const send = (message: object) => {
        if (settled) return;
        if (!child.connected) {
          finish(failure("transport"));
          return;
        }
        try {
          child.send(message, (error) => {
            if (error) finish(failure("transport"));
          });
        } catch {
          finish(failure("transport"));
        }
      };
      onAbort = () => finish(failure("aborted"));
      options.signal?.addEventListener("abort", onAbort, { once: true });
      timer = setTimeout(
        () => finish(failure("deadline")),
        Math.max(1, request.expires - Date.now()),
      );
      child.once("error", () => finish(failure("process")));
      child.once("exit", () => finish(failure("exit")));
      child.once("disconnect", () => finish(failure("transport")));
      child.on("message", (value: unknown) => {
        if (settled) return;
        if (Date.now() >= request.expires) {
          finish(failure("deadline"));
          return;
        }
        if (!value || typeof value !== "object" || Array.isArray(value)) {
          finish(failure("protocol"));
          return;
        }
        const message = value as HistoricalStagingMessage;
        if (message.kind === "page-read") {
          try {
            options.onPageRead?.();
          } catch {
            finish(failure("observer"));
          }
        } else if (message.kind === "failed") {
          finish(failure("operation", historicalStagingSqlState(message)));
        } else if (message.kind === "done") {
          if (inFlight) {
            finish(failure("protocol"));
            return;
          }
          try {
            finish(undefined, options.result(message));
          } catch {
            finish(failure("protocol"));
          }
        } else if (
          message.kind === "sql" && options.execute && !inFlight &&
          typeof message.id === "number" && Number.isSafeInteger(message.id) &&
          message.id === lastQueryId + 1 && message.query &&
          typeof message.query === "object" &&
          typeof (message.query as HistoricalStagingWireQuery).text === "string" &&
          Array.isArray((message.query as HistoricalStagingWireQuery).params)
        ) {
          const id = ++lastQueryId;
          inFlight = Promise.resolve()
            .then(() => {
              // Cancellation may arrive after queuing this request but before
              // its microtask begins. Do not start new SQL after that point.
              if (settled || options.signal?.aborted) throw failure("aborted");
              if (Date.now() >= request.expires) throw failure("deadline");
              return options.execute!(message.query as HistoricalStagingWireQuery, lifecycle.signal);
            })
            .then(
              (rows) => send({ id, rows }),
              (error: unknown) => send({
                id,
                error: "Historical preparation SQL failed",
                code: historicalStagingSqlState(error),
              }),
            )
            .finally(() => {
              inFlight = null;
            });
        } else {
          finish(failure("protocol"));
        }
      });
      if (options.signal?.aborted) onAbort();
      else if (Date.now() >= request.expires) finish(failure("deadline"));
      else send(request);
    });
  } catch (error) {
    // The production selector deliberately falls back on a miss. Keep resource
    // failure observable without logging child output or SQL/driver details.
    const detail = error as { reason?: FailureReason };
    failed = { reason: detail.reason, code: historicalStagingSqlState(error) };
    throw error;
  } finally {
    settled = true;
    lifecycle.abort(failure("aborted"));
    if (timer) clearTimeout(timer);
    if (onAbort) options.signal?.removeEventListener("abort", onAbort);
    // Kill before draining caller-owned SQL, then await BOTH. A timeout,
    // disconnect, message or error event alone is not a reaped process.
    try {
      if (!closed) child.kill("SIGKILL");
    } finally {
      try {
        await inFlight;
      } finally {
        await joined;
        // A result message is provisional until cleanup completes. An abort
        // during reaping must not return a newly usable preparation token.
        if (!failed && options.signal?.aborted) throw failure("aborted");
        if (!failed && Date.now() >= request.expires) throw failure("deadline");
        if (failed && failed.reason !== "aborted")
          console.warn(label, {
            operation: request.operation,
            ...failed,
            exitCode: child.exitCode,
            exitSignal: child.signalCode,
          });
      }
    }
  }
}
