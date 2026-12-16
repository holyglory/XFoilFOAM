import { createClient } from "@aerodb/db";
import { RetentionFiles } from "./retention-files";
import {
  NativeProcessorProbe, parseProcessorProbeArguments, probeProcessorWorkingFiles, type ProcessorProbeResult,
} from "./processor-working-file-probe";

async function main() {
  // There is deliberately no apply mode, default selector or batch invocation.
  const pins = parseProcessorProbeArguments(process.argv.slice(2));
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver")
    throw Error("Registered remote solver required");
  const abort = new AbortController();
  const stop = () => abort.abort();
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
  const client = createClient({
    max: 1,
    connection: {
      default_transaction_read_only: "on",
      statement_timeout: "4500ms",
      lock_timeout: "500ms",
      application_name: "processor-working-file-probe-preview",
    },
  });
  let result: ProcessorProbeResult;
  try {
    const volume = process.env.AIRFOILFOAM_DATA_DIR || "/data/airfoilfoam";
    const files = new RetentionFiles(volume, abort.signal);
    if (!files.available()) throw Error("Installed working-file preview verifier is unavailable");
    result = await probeProcessorWorkingFiles(client.db, files, pins, new NativeProcessorProbe(volume), abort.signal);
  } finally {
    abort.abort();
    await client.sql.end({ timeout: 5 });
    process.removeListener("SIGTERM", stop);
    process.removeListener("SIGINT", stop);
  }
  console.log(JSON.stringify(result));
}

try {
  await main();
} catch {
  // SQL, transport, configuration and provider exception details stay private.
  console.error("Processor working-file probe refused or did not complete");
  process.exitCode = 1;
}
