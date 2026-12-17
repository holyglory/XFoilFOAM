import { CRC32C, type File, type Storage } from "@google-cloud/storage";
import { createHash } from "node:crypto";
import { Readable } from "node:stream";
import { expect } from "vitest";

export const CONTOUR_FIXTURE_ACCOUNT = "retained-contour-fixture@isolated.iam.gserviceaccount.com";
export const CONTOUR_FIXTURE_GENERATION = "9007199254740993123";
export const contourSha256 = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");

interface StoredObject {
  bytes: Buffer;
  metadata: Record<string, unknown>;
}

/** Only cloud transport is replaced. Production metadata identity, full byte
 * hashing/decoding, generation pinning, private-bucket checks and DB proof run.
 * This transport has no network fallback, real token or application receipt. */
export function retainedContourCloudFixture(bucket = "isolated-retained-contours") {
  const objects = new Map<string, StoredObject>();
  const requests: Array<{ method: string; url: URL }> = [];
  const pinned: string[] = [];
  let uploads = 0, reads = 0;
  const state = {
    account: CONTOUR_FIXTURE_ACCOUNT,
    private: true,
    inheritedPrivacy: false,
    uniform: true,
    failRead: false,
    lateReadError: false,
    readBytes: undefined as ((bytes: Buffer) => Buffer) | undefined,
    metadata: undefined as ((metadata: Record<string, unknown>, read: number) => Record<string, unknown>) | undefined,
    afterUpload: undefined as (() => Promise<void>) | undefined,
  };
  let metadataReads = 0;
  const json = (value: unknown, status = 200) => new Response(JSON.stringify(value), {
    status, headers: { "content-type": "application/json" },
  });
  const observedMetadata = (stored: StoredObject) => {
    const metadata = structuredClone(stored.metadata);
    return state.metadata?.(metadata, ++metadataReads) ?? metadata;
  };
  const outputBytes = (stored: StoredObject) => state.failRead ? Buffer.from("corrupt PNG") :
    state.readBytes?.(Buffer.from(stored.bytes)) ?? Buffer.from(stored.bytes);
  const request: typeof fetch = async (input, options) => {
    const url = new URL(String(input)), method = options?.method ?? "GET";
    requests.push({ method, url });
    expect(options?.redirect).toBe("error");
    const headers = new Headers(options?.headers);
    if (url.hostname === "metadata.google.internal") {
      expect(method).toBe("GET");
      expect(headers.get("Metadata-Flavor")).toBe("Google");
      expect(headers.has("Authorization")).toBe(false);
      const base = "/computeMetadata/v1/instance/service-accounts/default/";
      if (url.pathname === base + "email")
        return new Response(state.account, { headers: { "Metadata-Flavor": "Google" } });
      if (url.pathname === base + "token") return new Response(JSON.stringify({
        access_token: "disposable-fixture-workload-token", token_type: "Bearer",
      }), { headers: { "Metadata-Flavor": "Google" } });
      throw new Error("Unexpected workload identity request");
    }
    expect(url.origin).toBe("https://storage.googleapis.com");
    expect(headers.get("Authorization")).toBe("Bearer disposable-fixture-workload-token");
    expect(headers.get("Accept-Encoding")).toBe("identity");
    expect(url.searchParams.has("key")).toBe(false);
    expect(url.searchParams.has("predefinedAcl")).toBe(false);
    const base = `/storage/v1/b/${bucket}`;
    if (url.pathname === base) {
      expect(method).toBe("GET");
      return json({ name: bucket, iamConfiguration: {
        uniformBucketLevelAccess: { enabled: state.uniform },
        publicAccessPrevention: state.inheritedPrivacy ? "inherited" : state.private ? "enforced" : "unspecified",
      } });
    }
    if (url.pathname === `/upload/storage/v1/b/${bucket}/o`) {
      expect(method).toBe("POST");
      expect(url.searchParams.get("uploadType")).toBe("multipart");
      expect(url.searchParams.get("ifGenerationMatch")).toBe("0");
      const boundary = headers.get("content-type")?.match(/boundary=([^;]+)$/)?.[1];
      expect(boundary).toBeTruthy();
      expect(Buffer.isBuffer(options?.body)).toBe(true);
      const body = options!.body as Buffer;
      const start = body.indexOf("\r\n\r\n") + 4;
      const split = body.indexOf(`\r\n--${boundary}\r\n`, start);
      const metadata = JSON.parse(body.subarray(start, split).toString("utf8"));
      const imageStart = body.indexOf("\r\n\r\n", split + 4) + 4;
      const ending = Buffer.from(`\r\n--${boundary}--\r\n`);
      expect(body.subarray(-ending.length)).toEqual(ending);
      const bytes = Buffer.from(body.subarray(imageStart, -ending.length));
      expect(metadata.cacheControl).toBe("private, no-store");
      expect(metadata).not.toHaveProperty("acl");
      expect(metadata.metadata.sha256).toBe(contourSha256(bytes));
      expect(metadata.metadata.byteSize).toBe(String(bytes.length));
      if (objects.has(metadata.name)) return json({ error: "Already exists" }, 412);
      const crc = new CRC32C();
      crc.update(bytes);
      const stored = { bytes, metadata: { ...metadata, bucket, generation: CONTOUR_FIXTURE_GENERATION,
        metageneration: "1", size: String(bytes.length), crc32c: crc.toString() } };
      objects.set(metadata.name, stored);
      uploads++;
      await state.afterUpload?.();
      return json(stored.metadata);
    }
    expect(method).toBe("GET");
    expect(url.pathname.startsWith(base + "/o/")).toBe(true);
    const key = decodeURIComponent(url.pathname.slice((base + "/o/").length));
    const stored = objects.get(key);
    if (!stored) return json({ error: "Not found" }, 404);
    const generation = url.searchParams.get("generation");
    if (generation) {
      pinned.push(generation);
      if (generation !== stored.metadata.generation) return json({ error: "Missing generation" }, 404);
    }
    if (url.searchParams.get("alt") === "media") {
      expect(generation).toBeTruthy();
      reads++;
      const bytes = outputBytes(stored);
      let step = 0;
      return new Response(new ReadableStream<Uint8Array>({ pull(controller) {
        if (step++ === 0) controller.enqueue(bytes);
        else if (state.lateReadError) controller.error(new Error("Late private object stream failure"));
        else controller.close();
      } }), { headers: { "content-type": "image/png" } });
    }
    return json(observedMetadata(stored));
  };
  const sdkBucket = (name: string): ReturnType<Storage["bucket"]> => {
    expect(name).toBe(bucket);
    return { file(key: string, options: { generation: string }) {
      const interceptors: File["interceptors"] = [];
      const exact = () => {
        let parameters: Parameters<File["interceptors"][number]["request"]>[0] = {
          uri: "", qs: { generation: Number(options.generation) },
        };
        for (const interceptor of interceptors) parameters = interceptor.request(parameters);
        expect(parameters.qs.generation).toBe(options.generation);
        pinned.push(String(parameters.qs.generation));
        const stored = objects.get(key);
        if (!stored || stored.metadata.generation !== parameters.qs.generation)
          throw Object.assign(new Error("Exact private object generation is unavailable"), { code: 404 });
        return stored;
      };
      return { interceptors, getMetadata: async () => [observedMetadata(exact())],
        createReadStream(streamOptions: unknown) {
          expect(streamOptions).toEqual({ validation: "crc32c", decompress: false });
          const bytes = outputBytes(exact());
          reads++;
          return Readable.from((async function* () {
            // Cross a real PNG chunk boundary and require consuming the tail.
            yield bytes.subarray(0, 33);
            yield bytes.subarray(33);
            if (state.lateReadError) throw new Error("Late private object stream failure");
          })());
        } };
    } } as unknown as ReturnType<Storage["bucket"]>;
  };
  return { bucket, objects, state, requests, pinned, request, sdkBucket,
    get uploads() { return uploads; }, get reads() { return reads; } };
}

export type RetainedContourCloudFixture = ReturnType<typeof retainedContourCloudFixture>;
