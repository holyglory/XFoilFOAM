import { createClient } from "@aerodb/db";
import { readFile } from "node:fs/promises";
import { parseProgressiveWorkerLateStopRecoveryInput } from "./progressive-worker-late-stop-recovery";
import { progressiveWorkerLateStopRecoveryCliError, recoverProgressiveWorkerLateStopStorageFromCli } from "./progressive-worker-late-stop-recovery-bootstrap";

const usage = "Usage: tsx src/progressive-worker-late-stop-recovery-cli.ts --manifest <json-file> [--dry-run|--apply]\nDefault: dry-run. Apply requires the fresh exact manifest.dryRun returned by inspection. One execution, 1..8 exact URANS originals; retained storage only.";

async function main() {
  const args = process.argv.slice(2);
  if (args.length === 1 && args[0] === "--help") { console.log(usage); return; }
  let manifest: string|undefined, mode: "--apply"|"--dry-run"|undefined;
  for (let index=0;index<args.length;index++) {
    if (args[index] === "--manifest" && manifest === undefined && args[index+1] && !args[index+1].startsWith("--"))
      manifest = args[++index];
    else if ((args[index] === "--apply" || args[index] === "--dry-run") && mode === undefined)
      mode = args[index] === "--apply" ? "--apply" : "--dry-run";
    else throw new Error(usage);
  }
  if (!manifest) throw new Error(usage);
  const text = await readFile(manifest,"utf8");
  if (Buffer.byteLength(text)>64*1024) throw new Error(usage);
  const input = parseProgressiveWorkerLateStopRecoveryInput(JSON.parse(text));
  const controller = new AbortController();
  const abort = () => controller.abort();
  process.once("SIGINT",abort); process.once("SIGTERM",abort);
  const client = createClient({max:1});
  try {
    const result = await recoverProgressiveWorkerLateStopStorageFromCli(client.db,input,{
      apply:mode === "--apply",signal:controller.signal,
    });
    console.log(JSON.stringify(result,null,2));
    if (result.points.some(point => point.outcome === "blocked" || point.outcome === "not_sent")) process.exitCode = 1;
  } finally {
    process.removeListener("SIGINT",abort); process.removeListener("SIGTERM",abort);
    await client.sql.end();
  }
}
main().catch((error: unknown) => {
  console.error(error instanceof Error && error.message === usage ? usage : progressiveWorkerLateStopRecoveryCliError(error));
  process.exitCode = 1;
});
