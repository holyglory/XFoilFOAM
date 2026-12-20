import { createHash } from "node:crypto";
import { canonicalAnalysisJson } from "@aerodb/db";

const UUID = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const SHA256 = /^[a-f0-9]{64}$/;
const MAX_JOBS = 8;

export const LEGACY_RANS_LIST_VERSION = 1 as const;
export const LEGACY_RANS_LIST_KIND = "legacy-rans-exact-list-scope" as const;
export const LEGACY_RANS_PREPARED_KIND = "legacy-rans-exact-list-prepared" as const;
export const LEGACY_RANS_APPLIED_KIND = "legacy-rans-exact-list-applied" as const;

export type LegacyRansExactListScope = {
  version: 1;
  kind: typeof LEGACY_RANS_LIST_KIND;
  jobs: string[];
};

export type LegacyRansListTiming = {
  elapsedMs: number;
  requests: number;
  responses: number;
  busy: number;
  routes: Record<"owner" | "original-media" | "evidence" | "other", number>;
};

export type LegacyRansListOperationResult = {
  receipt: unknown;
  timing: LegacyRansListTiming;
};

export type LegacyRansPreparedJob = {
  job: string;
  preview: Record<string, unknown>;
  preparedJobSha256: string;
  timing: LegacyRansListTiming;
};

export type LegacyRansPreparedArtifact = {
  version: 1;
  kind: typeof LEGACY_RANS_PREPARED_KIND;
  scope: LegacyRansExactListScope & { scopeSha256: string };
  jobs: LegacyRansPreparedJob[];
  reviewSha256: string;
};

export type LegacyRansAppliedJob = {
  job: string;
  preparedJobSha256: string;
  plan: string;
  receipt: Record<string, unknown>;
  timing: LegacyRansListTiming;
};

export type LegacyRansAppliedArtifact = {
  version: 1;
  kind: typeof LEGACY_RANS_APPLIED_KIND;
  scope: LegacyRansPreparedArtifact["scope"];
  reviewSha256: string;
  jobs: LegacyRansAppliedJob[];
};

export class LegacyRansListStopped extends Error {
  constructor(
    message: string,
    readonly failedJob: string,
    readonly completedJobs: Array<{ job: string; preparedJobSha256?: string; plan?: string;
      receipt?: Record<string, unknown>; timing?: LegacyRansListTiming }>,
    readonly failedTiming?: LegacyRansListTiming,
    options?: { cause?: unknown },
  ) {
    super(message, options);
    this.name = "LegacyRansListStopped";
  }
}

export class LegacyRansListOperationFailed extends Error {
  constructor(message: string, readonly timing: LegacyRansListTiming, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "LegacyRansListOperationFailed";
  }
}

function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function exactKeys(value: Record<string, unknown>, keys: readonly string[]) {
  const actual = Object.keys(value).sort();
  const expected = [...keys].sort();
  return actual.length === expected.length && actual.every((key, index) => key === expected[index]);
}

function digest(value: unknown) {
  return createHash("sha256").update(canonicalAnalysisJson(value)).digest("hex");
}

function scopePayload(scope: LegacyRansExactListScope) {
  return { version: scope.version, kind: scope.kind, jobs: scope.jobs };
}

function assertScope(value: unknown): asserts value is LegacyRansExactListScope {
  if (!record(value) || !exactKeys(value, ["version", "kind", "jobs"]) || value.version !== 1 ||
      value.kind !== LEGACY_RANS_LIST_KIND || !Array.isArray(value.jobs) || value.jobs.length < 1 ||
      value.jobs.length > MAX_JOBS || value.jobs.some(job => typeof job !== "string" || !UUID.test(job)) ||
      new Set(value.jobs).size !== value.jobs.length)
    throw Error("Invalid legacy RANS exact-list scope");
}

function assertTiming(value: unknown): asserts value is LegacyRansListTiming {
  const elapsedMs = record(value) ? value.elapsedMs : undefined;
  const requests = record(value) ? value.requests : undefined;
  const responses = record(value) ? value.responses : undefined;
  const busy = record(value) ? value.busy : undefined;
  const routes = record(value) ? value.routes : undefined;
  if (!record(value) || !exactKeys(value, ["elapsedMs", "requests", "responses", "busy", "routes"]) ||
      typeof elapsedMs !== "number" || !Number.isFinite(elapsedMs) || elapsedMs < 0 ||
      typeof requests !== "number" || !Number.isSafeInteger(requests) || requests < 0 ||
      typeof responses !== "number" || !Number.isSafeInteger(responses) || responses < 0 ||
      typeof busy !== "number" || !Number.isSafeInteger(busy) || busy < 0 || !record(routes) ||
      !exactKeys(routes, ["owner", "original-media", "evidence", "other"]) ||
      Object.values(routes).some(route => typeof route !== "number" || !Number.isSafeInteger(route) || route < 0))
    throw Error("Invalid legacy RANS phase timing");
}

function assertPreview(value: unknown, job: string): asserts value is Record<string, unknown> {
  if (!record(value) || value.version !== 1 || value.kind !== "legacy-closed-rans-retirement" || value.status !== "planned" ||
      value.job !== job || typeof value.plan !== "string" || !SHA256.test(value.plan) ||
      !Number.isSafeInteger(value.files) || Number(value.files) <= 0 ||
      !Number.isSafeInteger(value.allocatedBytes) || Number(value.allocatedBytes) <= 0 ||
      typeof value.inventorySha256 !== "string" || !SHA256.test(value.inventorySha256))
    throw Error("Invalid legacy RANS prepared preview");
}

function reviewPayload(scopeSha256: string, jobs: Array<{ job: string; preparedJobSha256: string }>) {
  return { version: 1, kind: "legacy-rans-reviewed-list", scopeSha256,
    jobs: jobs.map(({ job, preparedJobSha256 }) => ({ job, preparedJobSha256 })) };
}

export function legacyRansScopeSha256(scope: LegacyRansExactListScope) {
  assertScope(scope);
  return digest(scopePayload(scope));
}

export function legacyRansPreparedJobSha256(job: string, preview: Record<string, unknown>) {
  if (!UUID.test(job)) throw Error("Invalid legacy RANS job UUID");
  assertPreview(preview, job);
  return digest({ version: 1, kind: "legacy-rans-prepared-job", job, preview });
}

export function legacyRansReviewSha256(scopeSha256: string, jobs: Array<{ job: string; preparedJobSha256: string }>) {
  if (!SHA256.test(scopeSha256) || jobs.length < 1 || jobs.length > MAX_JOBS ||
      jobs.some(({ job, preparedJobSha256 }) => !UUID.test(job) || !SHA256.test(preparedJobSha256)) ||
      new Set(jobs.map(({ job }) => job)).size !== jobs.length)
    throw Error("Invalid legacy RANS reviewed-list identity");
  return digest(reviewPayload(scopeSha256, jobs));
}

function validatePreparedArtifact(value: unknown, scopeSha256: string, reviewSha256: string) {
  if (!record(value) || !exactKeys(value, ["version", "kind", "scope", "jobs", "reviewSha256"]) ||
      value.version !== 1 || value.kind !== LEGACY_RANS_PREPARED_KIND || value.reviewSha256 !== reviewSha256 ||
      !record(value.scope) || !exactKeys(value.scope, ["version", "kind", "jobs", "scopeSha256"]) ||
      value.scope.scopeSha256 !== scopeSha256)
    throw Error("Legacy RANS prepared artifact does not match the reviewed scope");
  const scope = { version: value.scope.version, kind: value.scope.kind, jobs: value.scope.jobs };
  assertScope(scope);
  if (legacyRansScopeSha256(scope) !== scopeSha256 || !Array.isArray(value.jobs) ||
      value.jobs.length !== scope.jobs.length)
    throw Error("Legacy RANS prepared scope hash is invalid");
  const jobs: LegacyRansPreparedJob[] = [];
  for (const [index, item] of value.jobs.entries()) {
    if (!record(item) || !exactKeys(item, ["job", "preview", "preparedJobSha256", "timing"]) ||
        item.job !== scope.jobs[index] || typeof item.job !== "string" ||
        typeof item.preparedJobSha256 !== "string" || !SHA256.test(item.preparedJobSha256))
      throw Error("Legacy RANS prepared jobs are out of scope or out of order");
    assertPreview(item.preview, item.job);
    assertTiming(item.timing);
    if (legacyRansPreparedJobSha256(item.job, item.preview) !== item.preparedJobSha256)
      throw Error("Legacy RANS prepared job identity changed");
    jobs.push({job:item.job, preview:item.preview, preparedJobSha256:item.preparedJobSha256, timing:item.timing});
  }
  if (legacyRansReviewSha256(scopeSha256, jobs) !== reviewSha256)
    throw Error("Legacy RANS reviewed hash is invalid");
  return {version:1, kind:LEGACY_RANS_PREPARED_KIND,
    scope:{...scope,scopeSha256}, jobs, reviewSha256};
}

export async function prepareLegacyClosedRansList(
  scope: LegacyRansExactListScope,
  run: (job: string) => Promise<LegacyRansListOperationResult>,
): Promise<LegacyRansPreparedArtifact> {
  assertScope(scope);
  const scopeSha256 = legacyRansScopeSha256(scope);
  const jobs: LegacyRansPreparedJob[] = [];
  for (const job of scope.jobs) {
    try {
      const {receipt, timing} = await run(job);
      assertPreview(receipt, job);
      assertTiming(timing);
      jobs.push({job, preview:receipt, preparedJobSha256:legacyRansPreparedJobSha256(job, receipt), timing});
    } catch (error) {
      throw new LegacyRansListStopped("Legacy RANS exact-list preparation held", job,
        jobs.map(({job: completedJob, preparedJobSha256}) => ({job:completedJob,preparedJobSha256})),
        error instanceof LegacyRansListOperationFailed ? error.timing : undefined, {cause:error});
    }
  }
  const reviewSha256 = legacyRansReviewSha256(scopeSha256, jobs);
  return {version:1,kind:LEGACY_RANS_PREPARED_KIND,scope:{...scope,scopeSha256},jobs,reviewSha256};
}

export async function applyLegacyClosedRansList(
  preparedValue: unknown,
  scopeSha256: string,
  reviewSha256: string,
  run: (job: string, plan: string) => Promise<LegacyRansListOperationResult>,
): Promise<LegacyRansAppliedArtifact> {
  if (!SHA256.test(scopeSha256) || !SHA256.test(reviewSha256))
    throw Error("Invalid legacy RANS reviewed scope or hash");
  const prepared = validatePreparedArtifact(preparedValue, scopeSha256, reviewSha256);
  const applied: LegacyRansAppliedJob[] = [];
  for (const item of prepared.jobs) {
    try {
      const {receipt, timing} = await run(item.job, item.preview.plan as string);
      if (!record(receipt) || receipt.version !== 1 || receipt.kind !== "legacy-closed-rans-retirement" ||
          receipt.job !== item.job || receipt.status !== "removed" ||
          receipt.plan !== item.preview.plan || receipt.files !== item.preview.files ||
          receipt.allocatedBytes !== item.preview.allocatedBytes ||
          receipt.inventorySha256 !== item.preview.inventorySha256)
        throw Error("Legacy RANS apply receipt differs from the reviewed preview");
      assertTiming(timing);
      applied.push({job:item.job,preparedJobSha256:item.preparedJobSha256,plan:item.preview.plan as string,
        receipt,timing});
    } catch (error) {
      throw new LegacyRansListStopped("Legacy RANS exact-list apply held", item.job,
        applied.map(({job, preparedJobSha256, plan, receipt, timing}) => ({job,preparedJobSha256,plan,receipt,timing})),
        error instanceof LegacyRansListOperationFailed ? error.timing : undefined, {cause:error});
    }
  }
  return {version:1,kind:LEGACY_RANS_APPLIED_KIND,scope:prepared.scope,
    reviewSha256:prepared.reviewSha256,jobs:applied};
}
