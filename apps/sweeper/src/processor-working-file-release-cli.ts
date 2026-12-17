import { createClient } from "@aerodb/db";
import { RetentionFiles } from "./retention-files";
import { NativeProcessorRelease } from "./processor-working-file-release-native";
import {
  parseProcessorReleaseArguments, releaseRegisteredProcessorWorkingFiles, unavailableProcessorDeployedReaders,
} from "./processor-working-file-release";

async function main() {
  const command = parseProcessorReleaseArguments(process.argv.slice(2));
  if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver") throw Error("Registered remote solver required");
  const abort = new AbortController();
  const stop = () => abort.abort();
  process.once("SIGINT", stop); process.once("SIGTERM", stop);
  let reader: ReturnType<typeof createClient> | undefined, fence: ReturnType<typeof createClient> | undefined;
  try {
    reader = createClient({ max: 1, connection: { default_transaction_read_only: "on", statement_timeout: "4500ms",
      lock_timeout: "500ms", application_name: "processor-release-read" } });
    fence = createClient({ max: 1, connection: { default_transaction_read_only: "off", statement_timeout: "4500ms",
      lock_timeout: "500ms", application_name: "processor-release-fence" } });
    const volume = process.env.AIRFOILFOAM_DATA_DIR || "/data/airfoilfoam";
    const result = await releaseRegisteredProcessorWorkingFiles(reader.db, fence.db, new RetentionFiles(volume, abort.signal),
      command, new NativeProcessorRelease(volume), unavailableProcessorDeployedReaders, abort.signal);
    return result;
  } finally {
    abort.abort();
    const closed = await Promise.allSettled([reader?.sql.end({ timeout: 5 }), fence?.sql.end({ timeout: 5 })]);
    process.removeListener("SIGINT", stop); process.removeListener("SIGTERM", stop);
    if (closed.some(item => item.status === "rejected")) throw Error("Processor release did not close");
  }
}

try { console.log(JSON.stringify(await main())); }
catch { console.error("Processor working-file release refused or did not complete"); process.exitCode = 1; }
