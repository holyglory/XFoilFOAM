import { CRC32C, type File, type Storage } from "@google-cloud/storage";
import { readFile } from "node:fs/promises";
import { Readable } from "node:stream";
import { expect } from "vitest";

/** Cloud transport only: the production store performs hashing, full stream
 * consumption, exact decimal pinning, and create-only retry verification. */
export function originalMediaCloudFixture(
  expectedBuckets: readonly string[] = ["isolated-original-media"],
) {
  const generation = "9007199254740993123";
  const objects = new Map<
    string,
    { bytes: Buffer; metadata: Record<string, any> }
  >();
  const state = {
    reads: 0,
    uploads: 0,
    failTail: false,
    corrupt: false,
    afterRead: undefined as (() => Promise<void>) | undefined,
  };
  const pins: string[] = [];
  const storage = {
    bucket(bucket: string) {
      expect(expectedBuckets).toContain(bucket);
      return {
        async upload(path: string, options: Record<string, any>) {
          expect(options.preconditionOpts).toEqual({ ifGenerationMatch: 0 });
          expect(options.metadata.cacheControl).toBe("private, no-store");
          state.uploads++;
          if (objects.has(options.destination))
            throw Object.assign(Error("already exists"), { code: 412 });
          const bytes = await readFile(path);
          const checksum = new CRC32C();
          checksum.update(bytes);
          objects.set(options.destination, {
            bytes,
            metadata: {
              ...options.metadata,
              generation,
              size: String(bytes.length),
              crc32c: checksum.toString(),
            },
          });
        },
        file(key: string) {
          const interceptors: File["interceptors"] = [];
          const object = (media = false) => {
            let request: Parameters<
              File["interceptors"][number]["request"]
            >[0] = { uri: "https://isolated.invalid", qs: {} };
            for (const interceptor of interceptors)
              request = interceptor.request(request);
            const pinned = request.qs.generation;
            if (media) expect(typeof pinned).toBe("string");
            if (pinned) pins.push(String(pinned));
            const stored = objects.get(key);
            if (!stored || (pinned && pinned !== stored.metadata.generation))
              throw Object.assign(Error("recorded generation is absent"), {
                code: 404,
              });
            return stored;
          };
          return {
            interceptors,
            getMetadata: async () => [structuredClone(object().metadata)],
            createReadStream: () =>
              Readable.from(
                (async function* () {
                  const bytes = object(true).bytes;
                  state.reads++;
                  yield bytes.subarray(0, Math.floor(bytes.length / 2));
                  if (state.failTail) throw Error("late readback failure");
                  yield state.corrupt
                    ? Buffer.alloc(bytes.length - Math.floor(bytes.length / 2))
                    : bytes.subarray(Math.floor(bytes.length / 2));
                  await state.afterRead?.();
                })(),
              ),
          };
        },
      };
    },
  } as unknown as Storage;
  return { storage, objects, state, pins, generation };
}
