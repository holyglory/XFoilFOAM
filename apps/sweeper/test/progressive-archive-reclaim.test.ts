import { createHash } from "node:crypto";
import { analysisContentHash } from "@aerodb/db";
import { afterEach, expect, it, vi } from "vitest";
import type { ProgressiveEvidenceCustodyReceipt } from "@aerodb/db";
import {
  preflightProgressiveArchive,
  progressiveArchiveReclaimReadTimeout,
  runArchiveReclaimPass,
} from "../src/progressive-archive-reclaim";
import { ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT } from "../src/progressive-worker-read-timeout";
import { evidenceReadTimeoutForPending } from "../src/progressive-worker-evidence-delivery";

const bytes = Buffer.from("immutable archive bytes");
const remote = {
  storedByteSize: bytes.length,
  storedSha256: createHash("sha256").update(bytes).digest("hex"),
  generation: "123",
} as ProgressiveEvidenceCustodyReceipt["remote"];
const headers = {
  "content-type": "application/zstd",
  "content-length": String(bytes.length),
  "x-content-sha256": remote.storedSha256,
  "x-gcs-generation": remote.generation,
};

afterEach(() => vi.unstubAllGlobals());

it("gives both archive queues work within the existing eight-claim pass", async () => {
  const legacy = vi.fn(async () => 4);
  const progressive = vi.fn(async () => 3);
  expect(await runArchiveReclaimPass(legacy, progressive)).toBe(7);
  expect(legacy).toHaveBeenCalledWith(4);
  expect(progressive).toHaveBeenCalledWith(4);
});

it("extends only repeated automatic reclaim report timeouts", () => {
  expect(
    progressiveArchiveReclaimReadTimeout({
      attemptCount: 1,
      lastError: ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT,
    }),
  ).toBeUndefined();
  expect(
    progressiveArchiveReclaimReadTimeout({
      attemptCount: 2,
      lastError: ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT,
    }),
  ).toBe(30_000);
  expect(
    progressiveArchiveReclaimReadTimeout(
      {
        attemptCount: 2,
        lastError: ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT,
      },
      { largeLocalJsonl: true },
    ),
  ).toBe(90_000);
  expect(
    progressiveArchiveReclaimReadTimeout({
      attemptCount: 2,
      lastError: "Progressive archive readback returned HTTP 503",
    }),
  ).toBeUndefined();
  expect(
    progressiveArchiveReclaimReadTimeout({
      attemptCount: 2,
      lastError: "Archived progressive full report read failed",
    }),
  ).toBeUndefined();
});

function automaticTimeoutPending(objectKey: string, reportByteSize = 9 * 1024 ** 2) {
  const executionId = "11111111-1111-4111-8111-111111111111";
  const bundle = "22222222-2222-4222-8222-222222222222";
  const identity = {
    sourceKind: "worker" as const,
    memberKind: "report" as const,
    executionId,
    sequence: 1,
    signature: "3".repeat(64),
    reportSha256: "4".repeat(64),
    reportByteSize,
    bucket: "reports",
    objectKey,
    generation: "1",
    mimeType: "application/gzip",
    compression: "gzip",
    archiveFormat: "jsonl",
    storedSha256: "5".repeat(64),
    storedByteSize: 2_389_795,
    crc32c: "AAAAAA==",
    memberCount: 6,
    firstSequence: 1,
    lastSequence: 6,
  };
  return {
    archive_bundle_id: bundle,
    archive_source_kind: "worker",
    archive_bucket: identity.bucket,
    archive_object_key: identity.objectKey,
    archive_generation: identity.generation,
    archive_mime_type: identity.mimeType,
    archive_compression: identity.compression,
    archive_format: identity.archiveFormat,
    archive_stored_sha256: identity.storedSha256,
    archive_stored_byte_size: identity.storedByteSize,
    archive_crc32c: identity.crc32c,
    archive_report_sha256: identity.reportSha256,
    archive_report_byte_size: identity.reportByteSize,
    archive_member_count: identity.memberCount,
    archive_first_sequence: identity.firstSequence,
    archive_last_sequence: identity.lastSequence,
    report_signature: identity.signature,
    failure_attempt_count: 2,
    failure_last_error: `${ARCHIVED_PROGRESSIVE_REPORT_READ_TIMEOUT} [bundle=${bundle}; archive=${analysisContentHash(identity)}; format=jsonl; storedBytes=${identity.storedByteSize}; memberBytes=${identity.reportByteSize}]`,
  };
}

it("gives the repeated large local JSONL delivery only its dedicated 90-second budget", () => {
  const executionId = "11111111-1111-4111-8111-111111111111";
  const local = automaticTimeoutPending(
    `progressive-reports/v1/worker/${executionId}/5555555555555555555555555555555555555555555555555555555555555555.jsonl.gz`,
  );
  expect(evidenceReadTimeoutForPending(local, executionId, 1)).toBe(90_000);
  expect(evidenceReadTimeoutForPending(local, executionId, 2)).toBeUndefined();
  expect(evidenceReadTimeoutForPending({ ...local, report_signature: "6".repeat(64) }, executionId, 1)).toBeUndefined();
  expect(evidenceReadTimeoutForPending({
    ...local, archive_report_byte_size: local.archive_report_byte_size + 301,
  }, executionId, 1)).toBeUndefined();
  const small = automaticTimeoutPending(local.archive_object_key, 7 * 1024 ** 2);
  expect(evidenceReadTimeoutForPending(small, executionId, 1)).toBe(30_000);
  const remote = automaticTimeoutPending(
    `progressive-reports/v1/remote/${executionId}/${"5".repeat(64)}.jsonl.gz`,
  );
  expect(evidenceReadTimeoutForPending(remote, executionId, 1)).toBe(30_000);
});

it("observes safe sibling completion before reporting a reclaim failure", async () => {
  let release: (value: number) => void = () => {};
  const progressive = vi.fn(
    () =>
      new Promise<number>((resolve) => {
        release = resolve;
      }),
  );
  let finished = false;
  const running = runArchiveReclaimPass(() => {
    throw new Error("legacy unavailable");
  }, progressive).catch((error) => {
    finished = true;
    return error;
  });
  await Promise.resolve();
  await Promise.resolve();
  expect(progressive).toHaveBeenCalledWith(4);
  expect(finished).toBe(false);
  release(1);
  expect(await running).toBeInstanceOf(AggregateError);
  expect(finished).toBe(true);
});

it("authenticates to the configured owner and reads every byte of the pinned archive", async () => {
  const fetcher = vi.fn().mockResolvedValue(new Response(bytes, { headers }));
  vi.stubGlobal("fetch", fetcher);
  const signal = new AbortController().signal;
  await preflightProgressiveArchive(
    "https://hub.example/api/sync/v1/evidence-uploads/test/download",
    "test-token",
    remote,
    signal,
  );
  expect(fetcher).toHaveBeenCalledWith(expect.any(String), {
    redirect: "error",
    signal,
    headers: {
      accept: "application/zstd",
      "accept-encoding": "identity",
      "x-xfoilfoam-solver-token": "test-token",
    },
  });
});

it.each([
  ["short", bytes.subarray(1), headers, 200],
  ["long", Buffer.concat([bytes, bytes]), headers, 200],
  ["changed", Buffer.alloc(bytes.length), headers, 200],
  ["generation", bytes, { ...headers, "x-gcs-generation": "124" }, 200],
  ["hash", bytes, { ...headers, "x-content-sha256": "f".repeat(64) }, 200],
  ["size", bytes, { ...headers, "content-length": "1" }, 200],
  ["mime", bytes, { ...headers, "content-type": "text/html" }, 200],
  ["unauthorized", bytes, headers, 403],
] as const)(
  "refuses %s without a complete immutable readback",
  async (_name, body, responseHeaders, status) => {
    vi.stubGlobal(
      "fetch",
      vi
        .fn()
        .mockResolvedValue(
          new Response(body, { headers: responseHeaders, status }),
        ),
    );
    await expect(
      preflightProgressiveArchive(
        "https://hub.example/archive",
        "test-token",
        remote,
        new AbortController().signal,
      ),
    ).rejects.toThrow();
  },
);

it("refuses a stream that fails after apparently complete data", async () => {
  const stream = new ReadableStream({
    start(controller) {
      controller.enqueue(bytes);
    },
    pull(controller) {
      controller.error(new Error("truncated transport"));
    },
  });
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue(new Response(stream, { headers })),
  );
  await expect(
    preflightProgressiveArchive(
      "https://hub.example/archive",
      "test-token",
      remote,
      new AbortController().signal,
    ),
  ).rejects.toThrow("truncated transport");
});
