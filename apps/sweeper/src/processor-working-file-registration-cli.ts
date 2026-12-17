import { createClient } from "@aerodb/db";
import { RetentionFiles } from "./retention-files";
import { NativeProcessorProbe } from "./processor-working-file-probe";
import type { ProcessorRecoveryResult } from "./processor-working-file-probe";
import { restoreRegisteredProcessorWorkingFiles } from "./processor-working-file-recovery";
import {
  parseProcessorRegistrationArguments, registerProcessorWorkingFiles, verifyRegisteredProcessorWorkingFiles,
  type ProcessorRegistrationResult,
} from "./processor-working-file-registration";

async function main() {
  const { mode, pins } = parseProcessorRegistrationArguments(process.argv.slice(2));
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver") throw Error("Registered remote solver required");
  const abort = new AbortController();
  const stop = () => abort.abort();
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
  let reader: ReturnType<typeof createClient> | undefined;
  let writer: ReturnType<typeof createClient> | undefined;
  let result: ProcessorRegistrationResult | ProcessorRecoveryResult;
  try {
    reader = createClient({ max: 1, connection: {
      default_transaction_read_only: "on", statement_timeout: "4500ms", lock_timeout: "500ms",
      application_name: "processor-working-file-registration-read",
    } });
    const volume = process.env.AIRFOILFOAM_DATA_DIR || "/data/airfoilfoam";
    const files = new RetentionFiles(volume, abort.signal);
    const native = new NativeProcessorProbe(volume);
    if (!files.available() || !native.available()) throw Error("Installed working-file verifier is unavailable");
    if (mode !== "verify-registered") {
      writer = createClient({ max: 1, connection: {
        default_transaction_read_only: "off", statement_timeout: "4500ms", lock_timeout: "500ms",
        application_name: "processor-working-file-registration-cas",
      } });
      result = mode === "register"
        ? await registerProcessorWorkingFiles(reader.db, writer.db, files, pins, native, abort.signal)
        : await restoreRegisteredProcessorWorkingFiles(reader.db, writer.db, files, pins, native,
          mode === "restore-apply", abort.signal);
    } else {
      result = await verifyRegisteredProcessorWorkingFiles(reader.db, files, pins, native, abort.signal);
    }
  } finally {
    abort.abort();
    // Wait for both pools even if one close fails; no detached work survives the CLI.
    const closed = await Promise.allSettled([reader?.sql.end({ timeout: 5 }), writer?.sql.end({ timeout: 5 })]);
    process.removeListener("SIGTERM", stop);
    process.removeListener("SIGINT", stop);
    if (closed.some(item => item.status === "rejected")) throw Error("Working-file verifier did not close");
  }
  console.log(JSON.stringify(result));
}

try { await main(); }
catch {
  // Never emit SQL, provider errors, child output, upstream addresses or credentials.
  console.error("Processor working-file registration refused or did not complete");
  process.exitCode = 1;
}
