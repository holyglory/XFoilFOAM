import type { DB } from "@aerodb/db";
import { sql } from "drizzle-orm";
import {
  canonicalProcessorRegistrationPins, processorRegistrationEntries,
  readProcessorRegistrationAuthority, validateProcessorRegistrationProof,
  type ProcessorProbePins, type ProcessorRegistrationEntry,
} from "@aerodb/db/processor-working-file-registration";
import type { ClosedProgressiveBackend } from "./closed-progressive-retention";
import {
  probeProcessorWorkingFiles, PROCESSOR_PROBE_DEADLINE_MS,
  type NativeProcessorProbe, type ProcessorProbeResult, type ProcessorRecoveryResult,
} from "./processor-working-file-probe";

const refused = () => Error("Processor working-file recovery refused or did not complete");

/** Restore the complete registered case from a new authenticated transfer.
 * No database receipt or execution/scientific row is written. Native locks
 * and the original scratch lease span the short database-only recheck. */
export async function restoreRegisteredProcessorWorkingFiles(
  readDb: DB, lockDb: DB, files: ClosedProgressiveBackend, request: ProcessorProbePins,
  native: Pick<NativeProcessorProbe, "available" | "restore">, apply: boolean,
  signal: AbortSignal, fetcher: typeof fetch = fetch,
): Promise<ProcessorRecoveryResult> {
  try {
    if (typeof apply !== "boolean" || process.env.AIRFOILFOAM_DEPLOYMENT_ROLE !== "remote-solver") throw refused();
    const pins = canonicalProcessorRegistrationPins(request);
    const deadline = AbortSignal.any([signal, AbortSignal.timeout(PROCESSOR_PROBE_DEADLINE_MS)]);
    const before = await readProcessorRegistrationAuthority(readDb, pins, "on", deadline);
    const saved = processorRegistrationEntries(before, pins).get(pins.source.casePath);
    if (!saved || JSON.stringify(canonicalProcessorRegistrationPins(saved.pins)) !== JSON.stringify(pins)) throw refused();
    let restored: ProcessorRecoveryResult | undefined;
    let authorizedProof: ProcessorProbeResult | undefined;
    await probeProcessorWorkingFiles(readDb, files, pins, {
      available: () => native.available(),
      verify: async (current, response, transferSignal) => {
        restored = await native.restore(current, response, transferSignal, apply, async proof => {
          if (authorizedProof) throw refused();
          validateProcessorRegistrationProof(proof, pins);
          if (!Object.entries(saved.proof).every(([key, value]) => proof[key as keyof ProcessorProbeResult] === value)) throw refused();
          const fresh: ProcessorRegistrationEntry = { ...saved, proof };
          // Neither remote/native work nor file publication runs inside this
          // transaction. The native peer waits with both locks and scratch held.
          await lockDb.transaction(async raw => {
            const tx = raw as unknown as DB;
            deadline.throwIfAborted();
            await tx.execute(sql`SELECT set_config('statement_timeout','4500ms',true),set_config('lock_timeout','500ms',true),
              set_config('idle_in_transaction_session_timeout','5000ms',true),set_config('jit','off',true)`);
            const locked = await tx.execute(sql`SELECT j.id FROM sim_jobs j JOIN sync_api_settings cfg ON cfg.id=1
              JOIN sync_sweep_promises p ON p.id::text=j.request_payload->>'syncPromiseId'
              JOIN registered_remote_solvers r ON r.id=cfg.remote_solver_registered_id
              WHERE j.id=${pins.source.engineJobId}::uuid AND current_setting('transaction_read_only')='off'
                AND r.revoked_at IS NULL FOR SHARE OF j,cfg,p,r`);
            if (locked.length !== 1) throw refused();
            const state = await readProcessorRegistrationAuthority(tx, pins, "off", deadline, saved, fresh);
            if (state.authority_sha256 !== saved.authoritySha256 || state.state_sha256 !== before.state_sha256 ||
                state.entry_matches !== true) throw refused();
            deadline.throwIfAborted();
          }, { isolationLevel: "serializable", accessMode: "read write" });
          deadline.throwIfAborted();
          authorizedProof = proof;
        });
        if (!authorizedProof) throw refused();
        return authorizedProof;
      },
    }, deadline, fetcher);
    if (!restored || !authorizedProof) throw refused();
    const after = await readProcessorRegistrationAuthority(readDb, pins, "on", deadline, saved,
      { ...saved, proof: authorizedProof });
    if (after.authority_sha256 !== saved.authoritySha256 || after.state_sha256 !== before.state_sha256 ||
        after.entry_matches !== true) throw refused();
    deadline.throwIfAborted();
    return restored;
  } catch { throw refused(); }
}
