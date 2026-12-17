import { randomUUID } from "node:crypto";
import { deflateSync } from "node:zlib";
import { describe, expect, it } from "vitest";
import { retainedAttemptContourSourceFixture } from "../../../packages/db/test/retained-attempt-contours-fixture";
import { RetainedAttemptContourGcsStore } from "../src/retained-attempt-contour-gcs";
import { retainedAttemptContourCli } from "../src/retained-attempt-contour-cli";
import { parseRetainedContourOperatorJson } from "../src/retained-attempt-contour-error";
import { decodeRetainedContourPng, RETAINED_CONTOUR_PNG_DECODER } from "../src/retained-attempt-contour-png";
import { CONTOUR_FIXTURE_ACCOUNT, CONTOUR_FIXTURE_GENERATION, contourSha256, retainedContourCloudFixture } from "./retained-attempt-contour-io-fixture";

const source = retainedAttemptContourSourceFixture({ executionId: randomUUID(), caseSlug: "retained-case", aoaDeg: 0,
  sourceInstanceId: "retained-source", remoteResultId: randomUUID(), remoteResultAttemptId: randomUUID() });

function chunk(name: string, data: Buffer) {
  const body = Buffer.concat([Buffer.from(name), data]);
  let crc = 0xffffffff;
  for (const byte of body) {
    crc ^= byte;
    for (let bit = 0; bit < 8; bit++) crc = (crc >>> 1) ^ ((crc & 1) ? 0xedb88320 : 0);
  }
  const length = Buffer.alloc(4), checksum = Buffer.alloc(4);
  length.writeUInt32BE(data.length);
  checksum.writeUInt32BE((crc ^ 0xffffffff) >>> 0);
  return Buffer.concat([length, body, checksum]);
}

function png(options: { raw?: Buffer; compressed?: Buffer; depth?: number; color?: number; interlace?: number;
  width?: number; extra?: Buffer[] } = {}) {
  const header = Buffer.alloc(13);
  header.writeUInt32BE(options.width ?? 990, 0);
  header.writeUInt32BE(660, 4);
  header[8] = options.depth ?? 8;
  header[9] = options.color ?? 0;
  header[12] = options.interlace ?? 0;
  return Buffer.concat([Buffer.from("89504e470d0a1a0a", "hex"), chunk("IHDR", header),
    ...(options.extra ?? []), chunk("IDAT", options.compressed ?? deflateSync(options.raw ?? grayRows(0))),
    chunk("IEND", Buffer.alloc(0))]);
}

function grayRows(level: number, filter = 0) {
  const raw = Buffer.alloc(991 * 660);
  for (let y = 0; y < 660; y++) {
    const row = y * 991;
    raw[row] = filter;
    // Independent constant-image residuals, not the decoder's filter routine.
    for (let x = 0; x < 990; x++) raw[row + x + 1] = filter === 0 ? level :
      filter === 1 ? (x === 0 ? level : 0) :
      filter === 2 ? (y === 0 ? level : 0) :
      filter === 3 ? (x === 0 && y === 0 ? level : x === 0 || y === 0 ? Math.ceil(level / 2) : 0) :
      x === 0 && y === 0 ? level : 0;
  }
  return raw;
}

function pixelDigest(r: number, g = r, b = r, a = 65535) {
  const pixel = Buffer.alloc(8);
  [r, g, b, a].forEach((value, index) => pixel.writeUInt16BE(value, index * 2));
  return contourSha256(Buffer.alloc(990 * 660 * 8, pixel));
}

describe("complete original PNG decode (isolated codec edge coverage)", () => {
  it.each([0, 1, 2, 3, 4])("decodes every pixel with filter %s to an independently known raster", filter => {
    expect(decodeRetainedContourPng(png({ raw: grayRows(87, filter) }))).toEqual({
      decoder: RETAINED_CONTOUR_PNG_DECODER, width: 990, height: 660, pixelSha256: pixelDigest(87 * 257),
    });
  });

  it("decodes all seven Adam7 passes and genuine 16-bit RGBA samples", () => {
    // Pass 3 starts at y=4, so a 660-row image has 82 rows, not 83.
    const passes = [[124, 83], [124, 83], [248, 82], [247, 165], [495, 165], [495, 330], [990, 330]];
    const raw = Buffer.concat(passes.map(([width, height]) => {
      const pass = Buffer.alloc((width + 1) * height, 87);
      for (let y = 0; y < height; y++) pass[y * (width + 1)] = 0;
      return pass;
    }));
    expect(decodeRetainedContourPng(png({ raw, interlace: 1 })).pixelSha256).toBe(pixelDigest(87 * 257));
    const extraPass3Row = Buffer.alloc(249, 87);
    extraPass3Row[0] = 0;
    const pass3End = (124 + 1) * 83 * 2 + (248 + 1) * 82;
    expect(() => decodeRetainedContourPng(png({ interlace: 1, raw: Buffer.concat([
      raw.subarray(0, pass3End), extraPass3Row, raw.subarray(pass3End),
    ]) }))).toThrow();
    const pixel = Buffer.from("ffff222200008000", "hex"), rgba = Buffer.alloc((990 * 8 + 1) * 660);
    for (let y = 0; y < 660; y++) rgba.fill(pixel, y * (990 * 8 + 1) + 1, (y + 1) * (990 * 8 + 1));
    expect(decodeRetainedContourPng(png({ raw: rgba, depth: 16, color: 6 })).pixelSha256)
      .toBe(pixelDigest(65535, 8738, 0, 32768));
  });

  it("reads packed palette samples through the final pixel", () => {
    const raw = Buffer.alloc((124 + 1) * 660);
    const extra = [chunk("PLTE", Buffer.from([24, 42, 99]))];
    expect(decodeRetainedContourPng(png({ raw, depth: 1, color: 3, extra })).pixelSha256)
      .toBe(pixelDigest(24 * 257, 42 * 257, 99 * 257));
    // x=989 occupies bit 2 in the last byte; all preceding pixels are valid.
    raw[raw.length - 1] = 4;
    expect(() => decodeRetainedContourPng(png({ raw, depth: 1, color: 3, extra }))).toThrow("palette index");
  });

  it("rejects valid-looking headers with incomplete, invalid or extra raster content", () => {
    const valid = png(), badCrc = Buffer.from(valid), badFilter = grayRows(0);
    badCrc[badCrc.length - 1] ^= 1;
    badFilter[659 * 991] = 5;
    const failures: Array<[string, Buffer]> = [
      ["chunk CRC", badCrc],
      ["wrong dimensions", png({ width: 989 })],
      ["last scanline filter", png({ raw: badFilter })],
      ["missing final pixel", png({ raw: grayRows(0).subarray(0, -1) })],
      ["extra final pixel", png({ raw: Buffer.concat([grayRows(0), Buffer.from([0])]) })],
      ["truncated zlib", png({ compressed: deflateSync(grayRows(0)).subarray(0, -3) })],
      ["unused compressed tail", png({ compressed: Buffer.concat([deflateSync(grayRows(0)), Buffer.from([0, 1])]) })],
      ["missing IEND", valid.subarray(0, -12)],
      ["trailing bytes", Buffer.concat([valid, Buffer.from([0])])],
      ["animated PNG", png({ extra: [chunk("acTL", Buffer.alloc(8))] })],
    ];
    for (const [label, bytes] of failures) expect(() => decodeRetainedContourPng(bytes), label).toThrow();
  });
});

describe("private original contour custody (real store and decoder)", () => {
  it("uploads and fully reads all eight original bytes, then replays create-only without overwriting", async () => {
    const cloud = retainedContourCloudFixture(), store = new RetainedAttemptContourGcsStore(cloud.bucket, CONTOUR_FIXTURE_ACCOUNT, cloud.request);
    let firstObject: Awaited<ReturnType<typeof store.putOriginal>> | undefined;
    for (let index = 0; index < source.images.length; index++) {
      const image = source.images[index], bytes = source.bytes[index];
      const object = await store.putOriginal(image, bytes);
      expect(object).toMatchObject({ remoteMediaId: image.remoteMediaId, generation: CONTOUR_FIXTURE_GENERATION,
        sha256: image.sha256, byteSize: image.byteSize, mimeType: "image/png", width: 990, height: 660 });
      expect(cloud.objects.get(object.objectKey)!.bytes).toEqual(bytes);
      if (index === 0) firstObject = object;
      expect(decodeRetainedContourPng(bytes).pixelSha256).toBe(pixelDigest(index * 29 * 257));
    }
    expect(cloud.reads).toBe(8);
    const replay = await store.putOriginal(source.images[0], source.bytes[0]);
    expect({ ...replay, verifiedAt: firstObject!.verifiedAt }).toEqual(firstObject);
    expect(cloud.uploads).toBe(8);
    expect(cloud.objects.size).toBe(8);
    expect(cloud.pinned.length).toBeGreaterThan(0);
    expect(new Set(cloud.pinned)).toEqual(new Set([CONTOUR_FIXTURE_GENERATION]));
    expect(cloud.requests.every(request => ["GET", "POST"].includes(request.method))).toBe(true);
  });

  it.each(["public", "inherited", "object-acl", "wrong-workload"])("refuses %s storage before any upload", async mode => {
    const cloud = retainedContourCloudFixture();
    if (mode === "public") cloud.state.private = false;
    if (mode === "inherited") cloud.state.inheritedPrivacy = true;
    if (mode === "object-acl") cloud.state.uniform = false;
    if (mode === "wrong-workload") cloud.state.account = "other@isolated.iam.gserviceaccount.com";
    const store = new RetainedAttemptContourGcsStore(cloud.bucket, CONTOUR_FIXTURE_ACCOUNT, cloud.request);
    await expect(store.putOriginal(source.images[0], source.bytes[0])).rejects.toThrow();
    expect(cloud.uploads).toBe(0);
  });

  it("does not contact cloud storage for changed source bytes or an undecodable PNG", async () => {
    const cloud = retainedContourCloudFixture(), store = new RetainedAttemptContourGcsStore(cloud.bucket, CONTOUR_FIXTURE_ACCOUNT, cloud.request);
    await expect(store.putOriginal(source.images[0], source.bytes[1])).rejects.toThrow("original bytes");
    const bytes = png({ raw: grayRows(0).subarray(0, -1) });
    await expect(store.putOriginal({ ...source.images[0], sha256: contourSha256(bytes), byteSize: bytes.length }, bytes)).rejects.toThrow();
    expect(cloud.requests).toEqual([]);
  });

  it.each(["truncated", "trailing", "changed", "late-error", "metadata", "metadata-race", "crc", "generation", "privacy"])(
    "refuses %s readback after consuming real streamed bytes", async mode => {
      const cloud = retainedContourCloudFixture(), store = new RetainedAttemptContourGcsStore(cloud.bucket, CONTOUR_FIXTURE_ACCOUNT, cloud.request);
      const object = await store.putOriginal(source.images[0], source.bytes[0]);
      if (mode === "truncated") cloud.state.readBytes = bytes => bytes.subarray(0, -1);
      if (mode === "trailing") cloud.state.readBytes = bytes => Buffer.concat([bytes, Buffer.from([0])]);
      if (mode === "changed") cloud.state.readBytes = bytes => { bytes[bytes.length - 1] ^= 1; return bytes; };
      if (mode === "late-error") cloud.state.lateReadError = true;
      if (mode === "metadata") cloud.state.metadata = metadata => ({ ...metadata, contentEncoding: "gzip" });
      if (mode === "metadata-race") {
        let count = 0;
        cloud.state.metadata = metadata => ({ ...metadata, metageneration: String(++count) });
      }
      if (mode === "crc") {
        object.crc32c = "AAAAAA==";
        cloud.objects.get(object.objectKey)!.metadata.crc32c = object.crc32c;
      }
      if (mode === "generation") cloud.objects.get(object.objectKey)!.metadata.generation = "9007199254740993124";
      if (mode === "privacy") cloud.state.private = false;
      await expect(store.readOriginal(object)).rejects.toThrow();
      expect(cloud.uploads).toBe(1);
      expect(cloud.objects.get(object.objectKey)!.bytes).toEqual(source.bytes[0]);
    },
  );
});

describe("bounded explicit contour operator command", () => {
  it("rejects duplicate keys and lossy identity metadata while keeping exact representable JSON", () => {
    expect(parseRetainedContourOperatorJson('{"generation":"9007199254740993123","value":0.125}'))
      .toEqual({ generation: "9007199254740993123", value: 0.125 });
    for (const json of ['{"version":2,"version":1}', '{"metadata":{"count":9007199254740993123456789}}',
      '{"metadata":{"value":0.123456789012345678901}}'])
      expect(() => parseRetainedContourOperatorJson(json)).toThrow("represented exactly");
  });

  it("rejects automatic discovery, source URLs, key files, and incomplete apply/readback commands", async () => {
    const receipts: unknown[] = [];
    for (const args of [["scan"], ["apply"], ["readback"], ["repair", "--all"],
      ["dry-run", "--source-url", "https://source.invalid"], ["dry-run", "--key-file", "/never-read.json"],
      ["apply", "--signature", "rounded"], ["readback", "--signature", "a".repeat(64)]])
      await expect(retainedAttemptContourCli(args, receipt => receipts.push(receipt))).rejects.toThrow();
    expect(receipts).toEqual([]);
  });
});
