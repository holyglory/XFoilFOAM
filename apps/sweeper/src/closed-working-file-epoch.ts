import { registeredWorkerArchiveOwner, type DB } from "@aerodb/db";
import { readRegisteredArchive, registeredArchiveAdmissionDelay } from "@aerodb/core/registered-archive-read";
import { CHECKPOINT_RETENTION_CAPABILITY, CHECKPOINT_RETENTION_HEADER } from "@aerodb/db/progressive-checkpoint-authority";
import { ArchiveAdmissionBusy } from "./registered-retention-owner";

const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
type EpochAffirmation = {version:1;epochId:string;campaignId:string;generationId:string;
  planRevisionId:string;workerInstance:string;checkedAt:string};
function exact(value: unknown, keys: string[]): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) &&
    Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value,key));
}

/** A fresh hub read, never a worker-cache or operator-supplied epoch assertion. */
export async function affirmClosedWorkingFileEpoch(db: DB, job: string,
  expected: {epochId:string;campaignId?:string}, signal: AbortSignal) {
  if (!uuid.test(job) || !uuid.test(expected.epochId) ||
      (expected.campaignId !== undefined && !uuid.test(expected.campaignId)))
    throw Error("Invalid requested current epoch scope");
  const owner = await registeredWorkerArchiveOwner(db, job);
  if (owner.envelope.scope.epochId !== expected.epochId)
    throw Error("Signed execution differs from the requested current epoch");
  const started = Date.now();
  const result = await readRegisteredArchive(`${owner.baseUrl}/progressive-executions/${job}` +
    `/historical-raw-archives/retention-owner?checkpoint=${CHECKPOINT_RETENTION_CAPABILITY}&workingFileReverification=v1`,
    owner.authToken,AbortSignal.any([signal,AbortSignal.timeout(10_000)]),"application/json");
  const busy = await registeredArchiveAdmissionDelay(result);
  if (busy !== null) {
    await result.body?.cancel();
    throw new ArchiveAdmissionBusy(busy);
  }
  if (result.status !== 200 || !result.body || result.headers.get("content-type")?.split(";")[0] !== "application/json" ||
      result.headers.get(CHECKPOINT_RETENTION_HEADER) !== CHECKPOINT_RETENTION_CAPABILITY) {
    await result.body?.cancel();
    throw Error(`Registered current-epoch affirmation unavailable (HTTP ${result.status})`);
  }
  const reader = result.body.getReader(), chunks: Uint8Array[] = [];
  let bytes = 0;
  try {
    for (;;) {
      const next = await reader.read();
      if (next.done) break;
      bytes += next.value.length;
      if (bytes > 2048) throw Error("Registered epoch affirmation exceeded its byte bound");
      chunks.push(next.value);
    }
  } finally { await reader.cancel().catch(() => undefined); reader.releaseLock(); }
  const parsed: unknown = JSON.parse(Buffer.concat(chunks).toString("utf8"));
  if (!exact(parsed,["version","executionId","solverId","promiseId","assignmentSignature","historicalRaw","workingFileReverification"]) ||
      parsed.version !== 1 || parsed.historicalRaw !== false ||
      !exact(parsed.workingFileReverification,["version","epochId","campaignId","generationId","planRevisionId","workerInstance","checkedAt"]))
    throw Error("Registered epoch affirmation has an unknown or incomplete response");
  const proof = parsed.workingFileReverification;
  if (proof.version !== 1 || !["epochId","campaignId","generationId","planRevisionId","workerInstance"]
      .every(key => typeof proof[key] === "string" && uuid.test(proof[key])) ||
      typeof proof.checkedAt !== "string" || !Number.isFinite(Date.parse(proof.checkedAt)))
    throw Error("Registered epoch affirmation has invalid identities or time");
  const checked = Date.parse(proof.checkedAt);
  if (parsed.executionId !== job || parsed.solverId !== owner.envelope.solverId ||
      parsed.promiseId !== owner.envelope.promiseId || parsed.assignmentSignature !== owner.envelope.contentSignature ||
      proof.epochId !== expected.epochId ||
      (expected.campaignId !== undefined && proof.campaignId !== expected.campaignId) ||
      proof.generationId !== owner.envelope.scope.generationId || proof.workerInstance !== owner.workerInstance ||
      checked < started - 30_000 || checked > Date.now() + 30_000 || Date.now() - checked > 30_000)
    throw Error("Registered current epoch or signed worker ownership changed");
  return {...proof as EpochAffirmation,executionId:job,solverId:owner.envelope.solverId,promiseId:owner.envelope.promiseId,
    assignmentSignature:owner.envelope.contentSignature};
}
