import { runRecoverProgressivePreciseSourceCli } from "@aerodb/db/recover-progressive-precise-source";
import { sweeperAttemptArchiveReader } from "./attempt-evidence-consumer-reader";

// Uses the ordinary generation-pinned archive transport. Inputs remain exact
// reviewed selections/manifests; original evidence is never read from JSON files.
await runRecoverProgressivePreciseSourceCli(process.argv.slice(2), {
  archiveReader: sweeperAttemptArchiveReader(),
});
