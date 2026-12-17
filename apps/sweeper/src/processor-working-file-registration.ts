import type { DB } from "@aerodb/db";
import { sql } from "drizzle-orm";
import {
  PROCESSOR_REGISTRATION_KEY as KEY,
  canonicalProcessorRegistrationPins,
  processorRegistrationAuthorityQuery as authorityQuery,
  processorRegistrationEntries as registrations,
  readProcessorRegistrationAuthority as readAuthority,
  validateProcessorRegistrationProof as validateProof,
  type ProcessorProbePins,
  type ProcessorRegistrationEntry,
} from "@aerodb/db/processor-working-file-registration";
import type { ClosedProgressiveBackend } from "./closed-progressive-retention";
import {
  parseProcessorProbeArguments, probeProcessorWorkingFiles, PROCESSOR_PROBE_DEADLINE_MS,
  type NativeProcessorProbe,
} from "./processor-working-file-probe";

export { canonicalProcessorRegistrationPins } from "@aerodb/db/processor-working-file-registration";
export type { ProcessorRegistrationEntry } from "@aerodb/db/processor-working-file-registration";

const refused = () => Error("Processor working-file registration refused or did not complete");

export type ProcessorRegistrationResult = {
  version: 1; registered: true; verified: true; casePath: string;
  scopeSha256: string; receiptSha256: string; authorizesCleanup: false;
};
export type ProcessorRegistrationMode = "register" | "verify-registered" | "restore-dry-run" | "restore-apply";

export function parseProcessorRegistrationArguments(args: string[]): {
  mode: ProcessorRegistrationMode; pins: ProcessorProbePins;
} {
  if (args.length !== 2 || !["--register", "--verify-registered", "--restore-dry-run", "--restore-apply"].includes(args[0]!)) throw refused();
  // Reuse every preview input bound, including duplicate-key and compact-JSON checks.
  const pins = canonicalProcessorRegistrationPins(parseProcessorProbeArguments(["--preview", args[1]!]));
  return { mode: args[0]!.slice(2) as ProcessorRegistrationMode, pins };
}

function result(pins: ProcessorProbePins): ProcessorRegistrationResult {
  return { version: 1, registered: true, verified: true, casePath: pins.source.casePath,
    scopeSha256: pins.scopeSha256, receiptSha256: pins.receiptSha256, authorizesCleanup: false };
}

/** No transfer or native/HTTP call is permitted inside this short transaction. */
async function compareAndSwap(db: DB, pins: ProcessorProbePins, entry: ProcessorRegistrationEntry,
  stateSha256: string, signal: AbortSignal) {
  const stored = await db.transaction(async raw => {
    const tx = raw as unknown as DB;
    signal.throwIfAborted();
    await tx.execute(sql`SELECT set_config('statement_timeout','4500ms',true),set_config('lock_timeout','500ms',true),
      set_config('idle_in_transaction_session_timeout','5000ms',true),set_config('jit','off',true)`);
    // Keep the worker, upstream and job identities fixed only for these DB reads/writes.
    const locked = await tx.execute(sql`SELECT j.id FROM sim_jobs j JOIN sync_api_settings cfg ON cfg.id=1
      JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
      WHERE j.id=${pins.source.engineJobId}::uuid AND current_setting('transaction_read_only')='off'
      FOR SHARE OF j,cfg,p`);
    if (locked.length !== 1) throw refused();
    const before = await readAuthority(tx, pins, "off", signal, entry);
    if (before.authority_sha256 !== entry.authoritySha256 || before.state_sha256 !== stateSha256) throw refused();
    if (registrations(before, pins).has(pins.source.casePath)) {
      // Exact JSONB equality, including every proof hash. An identical replay never writes.
      if (before.entry_matches !== true) throw refused();
    } else {
      signal.throwIfAborted();
      const changed = await tx.execute(sql`UPDATE sim_jobs AS target SET strip_report=jsonb_set(target.strip_report,
          ARRAY[${KEY}]::text[],coalesce(target.strip_report->${KEY},'{}'::jsonb)
            || jsonb_build_object(${pins.source.casePath}::text,${JSON.stringify(entry)}::jsonb),true)
        FROM (${authorityQuery(pins, "off")}) observed
        WHERE target.id=${pins.source.engineJobId}::uuid AND observed.authority_sha256=${entry.authoritySha256}
          AND observed.state_sha256=${stateSha256}
          AND target.strip_report->${KEY} IS NOT DISTINCT FROM
            ${before.has_registrations ? sql`${JSON.stringify(before.registrations)}::jsonb` : sql`NULL::jsonb`}
          AND NOT coalesce((target.strip_report->${KEY}) ? ${pins.source.casePath},false)
        RETURNING target.id`);
      // A missed CAS performs no write. End its short transaction before
      // reporting the conflict; never try to repair or replace the other owner.
      if (changed.length !== 1) return false;
    }
    const after = await readAuthority(tx, pins, "off", signal, entry);
    if (after.authority_sha256 !== entry.authoritySha256 || after.state_sha256 !== stateSha256 || after.entry_matches !== true) throw refused();
    signal.throwIfAborted();
    return true;
  }, { isolationLevel: "serializable", accessMode: "read write" });
  if (!stored) throw refused();
}

/** The result is produced here by the complete live probe, never supplied by a caller.
 * readDb must be strictly read-only; writeDb is used only after all I/O finishes. */
export async function registerProcessorWorkingFiles(
  readDb: DB, writeDb: DB, files: ClosedProgressiveBackend, request: ProcessorProbePins,
  native: Pick<NativeProcessorProbe, "available" | "verify">, signal: AbortSignal, fetcher: typeof fetch = fetch,
): Promise<ProcessorRegistrationResult> {
  try {
    const pins = canonicalProcessorRegistrationPins(request);
    if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver") throw refused();
    const deadline = AbortSignal.any([signal, AbortSignal.timeout(PROCESSOR_PROBE_DEADLINE_MS)]);
    const before = await readAuthority(readDb, pins, "on", deadline);
    const saved = registrations(before, pins).get(pins.source.casePath);
    if (saved && JSON.stringify(canonicalProcessorRegistrationPins(saved.pins)) !== JSON.stringify(pins)) throw refused();
    const proof = await probeProcessorWorkingFiles(readDb, files, pins, native, deadline, fetcher);
    validateProof(proof, pins);
    const entry: ProcessorRegistrationEntry = { version: 1, pins, authoritySha256: before.authority_sha256, proof };
    const after = await readAuthority(readDb, pins, "on", deadline, saved);
    if (after.authority_sha256 !== entry.authoritySha256 || after.state_sha256 !== before.state_sha256 ||
        (saved && after.entry_matches !== true)) throw refused();
    await compareAndSwap(writeDb, pins, entry, before.state_sha256, deadline);
    const confirmed = await readAuthority(readDb, pins, "on", deadline, entry);
    if (confirmed.authority_sha256 !== entry.authoritySha256 || confirmed.state_sha256 !== before.state_sha256 ||
        confirmed.entry_matches !== true) throw refused();
    deadline.throwIfAborted();
    return result(pins);
  } catch { throw refused(); }
}

/** Read the immutable registration before I/O, force a new remote proof, then
 * compare that exact full entry in PostgreSQL again. There is no write handle. */
export async function verifyRegisteredProcessorWorkingFiles(
  readDb: DB, files: ClosedProgressiveBackend, request: ProcessorProbePins,
  native: Pick<NativeProcessorProbe, "available" | "verify">, signal: AbortSignal, fetcher: typeof fetch = fetch,
): Promise<ProcessorRegistrationResult> {
  try {
    const pins = canonicalProcessorRegistrationPins(request);
    if (process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver") throw refused();
    const deadline = AbortSignal.any([signal, AbortSignal.timeout(PROCESSOR_PROBE_DEADLINE_MS)]);
    const before = await readAuthority(readDb, pins, "on", deadline);
    const saved = registrations(before, pins).get(pins.source.casePath);
    if (!saved || JSON.stringify(canonicalProcessorRegistrationPins(saved.pins)) !== JSON.stringify(pins)) throw refused();
    const proof = await probeProcessorWorkingFiles(readDb, files, pins, native, deadline, fetcher);
    validateProof(proof, pins);
    const fresh: ProcessorRegistrationEntry = { version: 1, pins, authoritySha256: before.authority_sha256, proof };
    const after = await readAuthority(readDb, pins, "on", deadline, saved, fresh);
    if (after.authority_sha256 !== fresh.authoritySha256 || after.state_sha256 !== before.state_sha256 ||
        after.entry_matches !== true) throw refused();
    deadline.throwIfAborted();
    return result(pins);
  } catch { throw refused(); }
}
