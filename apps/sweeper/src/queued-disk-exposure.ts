import type { DiskAdmissionConfig, LocalDiskJob } from "./disk-admission";

export const MAX_FORECAST_QUEUE_JOBS = 4096;
export const DEFAULT_DISK_ADMISSION_BATCH_SLOTS = 16;

function object(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function finiteList(value: unknown, positive: boolean): value is number[] {
  return (
    Array.isArray(value) &&
    value.length > 0 &&
    value.length <= 1024 &&
    Array.from(value).every(
      (entry) =>
        typeof entry === "number" &&
        Number.isFinite(entry) &&
        (!positive || entry > 0),
    )
  );
}

function requestCaseCount(
  request: Record<string, unknown> | null,
  exact = true,
): number | null {
  const angles = object(request?.aoa)?.angles;
  const chords = request?.chord_lengths;
  const speeds = request?.speeds;
  if (
    !Array.isArray(angles) ||
    !Array.isArray(chords) ||
    !Array.isArray(speeds) ||
    angles.length === 0 ||
    chords.length === 0 ||
    speeds.length === 0 ||
    (exact &&
      (!finiteList(angles, false) ||
        !finiteList(chords, true) ||
        !finiteList(speeds, true)))
  )
    return null;
  const cases = angles.length * chords.length * speeds.length;
  if (!Number.isSafeInteger(cases))
    throw new Error("Disk forecast exceeds finite storage bounds");
  return cases;
}

export function diskCaseReserve(
  fidelity: unknown,
  config: DiskAdmissionConfig,
): number | null {
  if (fidelity === "rans") return config.ransCaseReserveBytes ?? null;
  if (fidelity === "precalc") return config.precalcCaseReserveBytes ?? null;
  if (fidelity === "full") return config.fullCaseReserveBytes ?? null;
  return null;
}

/** Resolve only a complete, fresh execution contract; callers retain unknown reserves. */
export function exactDiskCaseReserve(
  job: LocalDiskJob,
  config: DiskAdmissionConfig,
): number | null {
  const payload = object(job.requestPayload);
  const request = object(payload?.engineRequest);
  const solver = object(request?.solver);
  const angles = object(request?.aoa)?.angles;
  if (
    !request ||
    !solver ||
    request.continue_from != null ||
    request.budget_override_s != null ||
    request.corrective_tail_periods != null ||
    !finiteList(angles, false) ||
    new Set(angles).size !== angles.length ||
    !Number.isSafeInteger(job.totalCases) ||
    job.totalCases !== requestCaseCount(request) ||
    !Number.isSafeInteger(job.completedCases) ||
    job.completedCases < 0 ||
    job.completedCases > job.totalCases ||
    typeof solver.force_transient !== "boolean" ||
    typeof solver.transient_fallback !== "boolean"
  )
    return null;
  let perCase: number | null;
  if (solver.force_transient) {
    // pipeline.run_case applies the requested URANS tier even when fallback is
    // enabled. Recovery/refinement keeps that tier; it does not upgrade a
    // forced preliminary solve to full fidelity (models.apply_urans_fidelity).
    if (solver.urans_fidelity !== "precalc" && solver.urans_fidelity !== "full")
      return null;
    perCase = diskCaseReserve(solver.urans_fidelity, config);
  } else if (solver.transient_fallback) {
    // A failed steady solve can retain its attempt and run a transient or a
    // whole-polar replacement. Keep the existing conservative full allowance.
    perCase = config.fullCaseReserveBytes ?? null;
  } else {
    perCase = config.ransCaseReserveBytes ?? null;
  }
  if (perCase === null) return null;
  if (payload?.uransFidelity != null) {
    const legacy = diskCaseReserve(payload.uransFidelity, config);
    if (legacy === null) return null;
    // Conflicting persisted hints cannot lower either interpretation.
    perCase = Math.max(perCase, legacy);
  }
  return perCase;
}

/** An ambiguous shape or continuation never earns a cheaper per-case forecast. */
export function unknownDiskJobReserve(
  job: LocalDiskJob,
  config: DiskAdmissionConfig,
): number {
  const request = object(object(job.requestPayload)?.engineRequest);
  // Bounds rejected by the exact-shape cap still represent possible storage;
  // count their array lengths without relaxing that cap or scanning the data.
  const requestedCases = requestCaseCount(request, false);
  const declaredCases =
    Number.isFinite(job.totalCases) && job.totalCases > 0
      ? Math.ceil(job.totalCases)
      : 1;
  if (!Number.isSafeInteger(declaredCases) || job.totalCases === Infinity)
    throw new Error("Disk forecast exceeds finite storage bounds");
  const totalCases = Math.max(
    declaredCases,
    requestedCases ?? 1,
  );
  const completedCases =
    Number.isSafeInteger(job.completedCases) &&
    job.completedCases >= 0 &&
    job.completedCases <= job.totalCases &&
    (requestedCases === null || requestedCases === job.totalCases)
      ? job.completedCases
      : 0;
  const remainingCases = Math.max(1, totalCases - completedCases);
  const bytes = Math.ceil(
    Math.max(
      config.jobReserveBytes,
      remainingCases *
        Math.max(
          config.ransCaseReserveBytes ?? 0,
          config.precalcCaseReserveBytes ?? 0,
          config.fullCaseReserveBytes ?? 0,
        ),
    ),
  );
  if (!Number.isSafeInteger(bytes) || bytes <= 0)
    throw new Error("Disk forecast exceeds finite storage bounds");
  return bytes;
}

export function queuedJobReserve(
  job: LocalDiskJob,
  config: DiskAdmissionConfig,
): number | null {
  if (job.completedCases !== 0) return null;
  const perCase = exactDiskCaseReserve(job, config);
  if (perCase === null) return null;
  const bytes = Math.ceil(job.totalCases * perCase);
  if (!Number.isSafeInteger(bytes) || bytes <= 0)
    throw new Error("Queued disk forecast exceeds finite storage bounds");
  return bytes;
}

export function queuedDiskExposure(
  jobs: readonly LocalDiskJob[],
  idleSlots: number,
  config: DiskAdmissionConfig,
) {
  if (
    !Number.isSafeInteger(idleSlots) ||
    idleSlots < 0 ||
    !Number.isSafeInteger(config.idleSlotReserveBytes) ||
    config.idleSlotReserveBytes <= 0
  )
    throw new Error(
      "Queued disk forecast requires finite storage and capacity bounds",
    );
  const standbySlots = Math.min(idleSlots, DEFAULT_DISK_ADMISSION_BATCH_SLOTS);
  const fallback = {
    reservedBytes: standbySlots * config.idleSlotReserveBytes,
    queuedCpuSlots: 0,
  };
  if (jobs.length > MAX_FORECAST_QUEUE_JOBS) return fallback;
  if (
    jobs.some(
      (job) =>
        !Number.isSafeInteger(job.admissionCpuSlots) ||
        (job.admissionCpuSlots ?? 0) < 1,
    )
  )
    throw new Error("Queued disk forecast requires exact planned CPU slots");
  const requests = jobs
    .map((job) => {
      const slots = job.admissionCpuSlots!;
      const known = queuedJobReserve(job, config);
      const bytes =
        known ??
        Math.max(
          unknownDiskJobReserve(job, config),
          slots * config.idleSlotReserveBytes,
        );
      if (!Number.isSafeInteger(bytes) || bytes < 0)
        throw new Error("Queued disk forecast exceeds finite storage bounds");
      return { slots, bytes };
    })
    .sort((left, right) => {
      const order =
        BigInt(right.bytes) * BigInt(left.slots) -
        BigInt(left.bytes) * BigInt(right.slots);
      return order > 0n ? 1 : order < 0n ? -1 : 0;
    });
  let remaining = idleSlots;
  let reservedBytes = 0;
  for (const request of requests) {
    const slots = Math.min(remaining, request.slots);
    reservedBytes += Number(
      (BigInt(request.bytes) * BigInt(slots) + BigInt(request.slots) - 1n) /
        BigInt(request.slots),
    );
    remaining -= slots;
    if (remaining === 0) break;
  }
  reservedBytes +=
    Math.min(remaining, DEFAULT_DISK_ADMISSION_BATCH_SLOTS) *
    config.idleSlotReserveBytes;
  if (!Number.isSafeInteger(reservedBytes) || reservedBytes < 0)
    throw new Error("Queued disk forecast exceeds finite storage bounds");
  return { reservedBytes, queuedCpuSlots: idleSlots - remaining };
}
