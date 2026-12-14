import { createReadStream, type ReadStream } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable } from "node:stream";
import { afterEach, expect, it } from "vitest";
import { ownReadable } from "../src/owned-readable";

const directories: string[] = [];
afterEach(async () => {
  await Promise.all(directories.splice(0).map((path) => rm(path, { recursive: true, force: true })));
});

async function fixture() {
  const root = await mkdtemp(join(tmpdir(), "owned-readable-"));
  directories.push(root);
  const path = join(root, "synthetic.bin");
  await writeFile(path, Buffer.alloc(512 * 1024, 0x5a));
  return path;
}

it("joins a pending open and makes cleanup idempotent", async () => {
  const owner = ownReadable(createReadStream(await fixture(), { start: 17, end: 65552 }));
  const first = owner.close();
  expect(owner.close()).toBe(first);
  await first;
  expect(owner.stream.closed).toBe(true);
  expect(owner.stream).toHaveProperty("fd", null);
});

it("keeps a source read error observable while cleanup closes the descriptor", async () => {
  const path = await fixture();
  const owner = ownReadable(createReadStream(path + ".missing"));
  await once(owner.stream, "error");
  expect(() => owner.throwIfFailed()).toThrow();
  await owner.close();
  expect(owner.stream.closed).toBe(true);
  expect(owner.stream).toHaveProperty("fd", null);
});

it.each([false, true])("closes the inner file before its multipart wrapper completes (failure=%s)", async (failure) => {
  const path = await fixture();
  let member: ReadStream | undefined;
  const source = Readable.from((async function* () {
    const inner = ownReadable(createReadStream(path));
    member = inner.stream;
    try {
      for await (const chunk of inner.stream) yield chunk;
    } finally {
      await inner.close();
    }
  })());
  const outer = ownReadable(source);
  try {
    const iterator = source[Symbol.asyncIterator]();
    await iterator.next();
    if (failure) throw new Error("synthetic early response failure");
  } catch (error) {
    expect(failure).toBe(true);
    expect((error as Error).message).toBe("synthetic early response failure");
  } finally {
    await outer.close();
  }
  expect(source.closed).toBe(true);
  expect(member!.closed).toBe(true);
  expect(member!).toHaveProperty("fd", null);
});
