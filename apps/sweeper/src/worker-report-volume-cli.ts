import { configuredDeploymentRole } from "./config";
import { storeWorkerReportVolume } from "./worker-report-volume";
import { pathToFileURL } from "node:url";
import type { Readable } from "node:stream";

// Keep the exact CLI checks, atomic installation and readback inside the
// caller's short transfer fence without spawning another process under lock.
export async function workerReportVolumeCommand(
  [command, storedSha256, rawSize, ...extra]: string[],
  stream: Readable,
) {
  if (
    configuredDeploymentRole() !== "remote-solver" ||
    command !== "store" ||
    !storedSha256 ||
    !rawSize ||
    !/^[1-9][0-9]*$/.test(rawSize) ||
    extra.length
  )
    throw new Error("Expected store SHA256 BYTE_SIZE on the source worker");
  const identity = { storedSha256, storedByteSize: Number(rawSize) };
  await storeWorkerReportVolume(stream, identity);
  return { ...identity, verified: true };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  console.log(JSON.stringify(await workerReportVolumeCommand(process.argv.slice(2), process.stdin)));
