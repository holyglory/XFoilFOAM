import { createHash } from "node:crypto";
import { chmod, link, mkdtemp, readFile, readdir, rename, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { deflateSync } from "node:zlib";
import { describe, expect, it, onTestFinished } from "vitest";
import { readRecordedDiagnosticProof, type ReadRecordedDiagnosticProofInput } from "../src/recorded-diagnostic-proof";

// Intentionally isolated format/provenance fixtures: no solver, database,
// geometry, coefficients, or CFD evidence is created. The private AG09 native
// journey remains the acceptance proof for genuine source-field rendering.
const sha = (bytes: string | Buffer) => createHash("sha256").update(bytes).digest("hex");
const u32 = (value: number) => { const bytes = Buffer.alloc(4); bytes.writeUInt32BE(value); return bytes; };
const u16 = (value: number) => { const bytes = Buffer.alloc(2); bytes.writeUInt16BE(value); return bytes; };
const atom = (type: string, ...data: Buffer[]) => {
  const contents = Buffer.concat(data);
  return Buffer.concat([u32(contents.length + 8), Buffer.from(type, "latin1"), contents]);
};
const full = (flags = 0) => u32(flags);

function crc(bytes: Buffer): number {
  let value = 0xffffffff;
  for (const byte of bytes) {
    value ^= byte;
    for (let bit = 0; bit < 8; bit++) value = (value >>> 1) ^ ((value & 1) ? 0xedb88320 : 0);
  }
  return (value ^ 0xffffffff) >>> 0;
}

function pngChunk(type: string, contents: Buffer): Buffer {
  const payload = Buffer.concat([Buffer.from(type), contents]);
  return Buffer.concat([u32(contents.length), payload, u32(crc(payload))]);
}

function pngFixture(options: { filter?: number; extra?: Buffer; width?: number; compressed?: Buffer } = {}): Buffer {
  const ihdr = Buffer.alloc(13);
  ihdr.writeUInt32BE(options.width ?? 16, 0); ihdr.writeUInt32BE(16, 4); ihdr[8] = 8; ihdr[9] = 6;
  const pixels = Buffer.alloc(16 * (16 * 4 + 1), 128);
  for (let row = 0; row < 16; row++) pixels[row * 65] = options.filter ?? 0;
  return Buffer.concat([Buffer.from("89504e470d0a1a0a", "hex"), pngChunk("IHDR", ihdr), options.extra ?? Buffer.alloc(0),
    pngChunk("IDAT", options.compressed ?? deflateSync(pixels)), pngChunk("IEND", Buffer.alloc(0))]);
}

class BitWriter {
  private readonly bits: number[] = [];
  put(value: number, count: number): void {
    for (let bit = count - 1; bit >= 0; bit--) this.bits.push((value >>> bit) & 1);
  }
  ue(value: number): void {
    const word = value + 1, count = Math.floor(Math.log2(word));
    this.put(0, count); this.put(word, count + 1);
  }
  align(): void { while (this.bits.length % 8) this.put(0, 1); }
  finish(header: number): Buffer {
    this.put(1, 1); this.align();
    const raw = Buffer.alloc(this.bits.length / 8);
    this.bits.forEach((value, index) => { raw[index >>> 3] |= value << (7 - (index & 7)); });
    const escaped = [header];
    let zeros = 0;
    for (const byte of raw) {
      if (zeros >= 2 && byte <= 3) { escaped.push(3); zeros = 0; }
      escaped.push(byte); zeros = byte === 0 ? zeros + 1 : 0;
    }
    return Buffer.from(escaped);
  }
}

// A real 16x16 AVC stream using lossless I_PCM macroblocks. Building
// this tiny format fixture avoids installing ffmpeg in the sweeper or mocking
// its decoder. High 4:4:4 uses an IDR followed by P pictures, like native replay.
type AvcProfile = "baseline" | "high" | "high444";
function avcFixture(count: number, profile: AvcProfile = "baseline"): { sps: Buffer; pps: Buffer; samples: Buffer[] } {
  const high = profile !== "baseline", chroma444 = profile === "high444";
  const s = new BitWriter();
  s.put(chroma444 ? 244 : high ? 100 : 66, 8); s.put(0, 8); s.put(10, 8); s.ue(0);
  if (high) {
    s.ue(chroma444 ? 3 : 1);
    if (chroma444) s.put(0, 1); // No separate colour planes.
    s.ue(0); s.ue(0); s.put(0, 1); s.put(0, 1);
  }
  s.ue(0); s.ue(chroma444 ? 0 : 2);
  if (chroma444) s.ue(2); // Six-bit picture order, as in native replay.
  s.ue(chroma444 ? 1 : 0);
  s.put(0, 1); s.ue(0); s.ue(0); s.put(1, 1); s.put(1, 1); s.put(high ? 1 : 0, 1);
  if (high) { s.ue(0); s.ue(1); s.ue(0); s.ue(1); }
  s.put(0, 1);
  const p = new BitWriter();
  p.ue(0); p.ue(0); p.put(0, 1); p.put(0, 1); p.ue(0); p.ue(0); p.ue(0);
  p.put(0, 1); p.put(0, 2); p.ue(0); p.ue(0); p.ue(0); p.put(0, 1); p.put(0, 1); p.put(0, 1);
  const samples = Array.from({ length: count }, (_, index) => {
    const picture = new BitWriter(), predicted = chroma444 && index > 0;
    picture.ue(0); picture.ue(predicted ? 0 : 2); picture.ue(0); picture.put(predicted ? index : 0, 4);
    if (!predicted) picture.ue(index);
    if (chroma444) picture.put(index * 2, 6);
    if (predicted) {
      picture.put(0, 1); // Default reference count.
      picture.put(0, 1); // Unmodified reference list.
      picture.put(0, 1); // Sliding-window reference marking.
    } else {
      picture.put(0, 1); picture.put(0, 1);
    }
    picture.ue(0); // Zero slice QP delta.
    if (predicted) picture.ue(0); // No skipped macroblocks.
    picture.ue(predicted ? 30 : 25); picture.align();
    for (let pixel = 0; pixel < (chroma444 ? 768 : 384); pixel++) picture.put(pixel < 256 ? 32 + index * 16 : 128, 8);
    const nal = picture.finish(predicted ? 0x41 : 0x65);
    return Buffer.concat([u32(nal.length), nal]);
  });
  return { sps: s.finish(0x67), pps: p.finish(0x68), samples };
}

function mp4Fixture(count = 2, duplicateFirst = false, profile: AvcProfile = "baseline"): Buffer {
  const { sps, pps, samples } = avcFixture(count, profile);
  const high = profile !== "baseline", chroma444 = profile === "high444";
  const dimension = chroma444 ? 15 : high ? 14 : 16;
  if (duplicateFirst) samples[0] = Buffer.concat([samples[0], samples[0]]);
  const ftyp = atom("ftyp", Buffer.from("isom"), u32(512), Buffer.from("isomiso2avc1mp41"));
  const mdat = atom("mdat", ...samples), movieHeader = Buffer.alloc(100), trackHeader = Buffer.alloc(84);
  movieHeader.writeUInt32BE(1000, 12); movieHeader.writeUInt32BE(count * 2000, 16);
  movieHeader.writeUInt32BE(65536, 20); movieHeader.writeUInt16BE(256, 24); movieHeader.writeUInt32BE(2, 96);
  trackHeader.writeUInt32BE(7, 0); trackHeader.writeUInt32BE(1, 12); trackHeader.writeUInt32BE(count * 2000, 20);
  trackHeader.writeUInt32BE(dimension * 65536, 76); trackHeader.writeUInt32BE(dimension * 65536, 80);
  for (const [buffer, offset] of [[movieHeader, 36], [trackHeader, 40]] as const) {
    [65536, 0, 0, 0, 65536, 0, 0, 0, 1073741824].forEach((value, index) => buffer.writeUInt32BE(value, offset + index * 4));
  }
  const mediaHeader = Buffer.alloc(24);
  mediaHeader.writeUInt32BE(16384, 12); mediaHeader.writeUInt32BE(count * 32768, 16); mediaHeader.writeUInt16BE(0x55c4, 20);
  const sample = Buffer.alloc(78);
  sample.writeUInt16BE(1, 6); sample.writeUInt16BE(dimension, 24); sample.writeUInt16BE(dimension, 26);
  sample.writeUInt32BE(72 * 65536, 28); sample.writeUInt32BE(72 * 65536, 32);
  sample.writeUInt16BE(1, 40); sample.writeUInt16BE(24, 74); sample.writeUInt16BE(65535, 76);
  const avcC = atom("avcC", Buffer.from([1, sps[1], sps[2], sps[3], 255, 225]), u16(sps.length), sps,
    Buffer.from([1]), u16(pps.length), pps, high ? Buffer.from([chroma444 ? 0xff : 0xfd, 0xf8, 0xf8, 0]) : Buffer.alloc(0));
  const syncSamples = samples.flatMap((bytes, index) => (bytes[4] & 31) === 5 ? [u32(index + 1)] : []);
  const stbl = atom("stbl",
    atom("stsd", full(), u32(1), atom("avc1", sample, avcC)),
    atom("stts", full(), u32(1), u32(count), u32(32768)),
    atom("stsc", full(), u32(1), u32(1), u32(count), u32(1)),
    atom("stsz", full(), u32(0), u32(count), ...samples.map(bytes => u32(bytes.length))),
    atom("stco", full(), u32(1), u32(ftyp.length + 8)),
    atom("stss", full(), u32(syncSamples.length), ...syncSamples));
  const dinf = atom("dinf", atom("dref", full(), u32(1), atom("url ", full(1))));
  const minf = atom("minf", atom("vmhd", full(1), Buffer.alloc(8)), dinf, stbl);
  const mdia = atom("mdia", atom("mdhd", mediaHeader),
    atom("hdlr", full(), u32(0), Buffer.from("vide"), Buffer.alloc(12), Buffer.from("VideoHandler\0")), minf);
  return Buffer.concat([ftyp, mdat, atom("moov", atom("mvhd", movieHeader), atom("trak", atom("tkhd", trackHeader), mdia))]);
}

type Instant = { sourceTime: string; actualTime: number };
type Artifact = { path: string; mimeType: string; byteSize: number; sha256: string; frameCount: number; sourceTime?: string; actualTime?: number };
type Missing = Instant & { missingSourceFields: string[] };
type Available = Instant & { sourceFields: string[]; valueOperation: string };
type Field = { sourceFields: string[]; valueOperation: string; frames: Available[]; unavailableFrames: Missing[];
  still: Artifact; video: Artifact | null; videoUnavailableReason?: string };

async function fixture(native: string[][] = [["U", "p", "k", "nut"], ["U", "p", "k", "nut"]]) {
  const directory = await mkdtemp(join(tmpdir(), "recorded-diagnostic-proof-"));
  await chmod(directory, 0o700);
  onTestFinished(() => rm(directory, { recursive: true, force: true }));
  const times = ["1.2500", "2.5"].slice(0, native.length);
  const specifications: Record<string, [string[], string]> = {
    velocity_magnitude: [["U"], "magnitude_of_recorded_velocity"],
    velocity_x: [["U"], "recorded_velocity_x"], velocity_y: [["U"], "recorded_velocity_y"],
    pressure: [["p"], "recorded_scalar"], pressure_coefficient: [["p"], "original_reference_pressure_coefficient"],
    vorticity: [["U"], "curl_of_recorded_velocity"], turbulent_kinetic_energy: [["k"], "recorded_scalar"],
    turbulent_viscosity: [["nut"], "recorded_scalar"],
  };
  const fields: Record<string, Field> = {}, unavailableFields: Record<string, { missingSourceFields: string[]; frames: Missing[] }> = {};
  const used = new Set<string>();
  const artifact = async (field: string, image: boolean, count: number): Promise<Artifact> => {
    const bytes = image ? pngFixture() : mp4Fixture(count), path = `${field}.${image ? "png" : "mp4"}`;
    await writeFile(join(directory, path), bytes, { mode: 0o600 });
    return { path, mimeType: image ? "image/png" : "video/mp4", byteSize: bytes.length, sha256: sha(bytes), frameCount: count };
  };
  for (const [field, [dependencies, operation]] of Object.entries(specifications)) {
    const available: Available[] = [], missing: Missing[] = [];
    native.forEach((names, index) => {
      const sourceFields = field === "vorticity" && names.includes("vorticity") ? ["vorticity"] : dependencies;
      const absent = sourceFields.filter(name => !names.includes(name));
      const instant = { sourceTime: times[index], actualTime: Number(times[index]) };
      if (absent.length) missing.push({ ...instant, missingSourceFields: absent });
      else available.push({ ...instant, sourceFields, valueOperation: sourceFields[0] === "vorticity" ? "recorded_vector_z" : operation });
    });
    if (!available.length) {
      unavailableFields[field] = { missingSourceFields: [...new Set(missing.flatMap(row => row.missingSourceFields))].sort(), frames: missing };
      continue;
    }
    const operations = [...new Set(available.map(row => row.valueOperation))];
    const sourceFields = [...new Set(available.flatMap(row => row.sourceFields))].sort();
    sourceFields.forEach(name => used.add(name));
    const last = available[available.length - 1];
    fields[field] = { sourceFields, valueOperation: operations.length === 1 ? operations[0] : "per_recorded_frame", frames: available,
      unavailableFrames: missing, still: { ...await artifact(field, true, 1), sourceTime: last.sourceTime, actualTime: last.actualTime },
      video: available.length >= 2 ? await artifact(field, false, available.length) : null,
      ...(available.length === 1 ? { videoUnavailableReason: "fewer_than_two_distinct_recorded_times" } : {}) };
  }
  const manifest = {
    schemaVersion: 1, kind: "recorded-time-diagnostic-media", scientificAcceptance: "not_assessed", temporalStatistic: "none",
    attemptId: "format-only-attempt", provenanceSignature: sha("format-only provenance"),
    archiveSha256: sha("format-only archive pin"), sourceManifestSha256: sha("format-only source pin"),
    referenceSha256: sha("format-only reference pin"), conversionMetadataSha256: sha("format-only conversion pin"),
    nativeExecutableSha256: sha("format-only executable pin"), geometrySha256: sha("format-only geometry pin"),
    reference: { schemaVersion: 1, setupSha256: sha("format-only setup pin"), chord: 0.15, freestreamSpeed: 25, reportedCoefficients: null },
    initialOwner: { uid: process.geteuid!(), gid: process.getegid!() },
    frameCount: times.length, frames: native.map((names, index) => ({ sourceTime: times[index], actualTime: Number(times[index]),
      path: `VTK/state_${index}/internal.vtu`, byteSize: 1, sha256: sha(`format-only converted pin ${index}`), fields: names })),
    playback: { fps: 0.5, secondsPerFrame: 2, timing: "uniform_hold_with_exact_source_time_captions", repeatedFrames: false, interpolatedFrames: false },
    fields, unavailableFields,
    nativeFieldsWithoutImageStyle: [...new Set(native.flat())].filter(name => !used.has(name)).sort(),
  };
  const save = async (): Promise<ReadRecordedDiagnosticProofInput> => {
    const bytes = Buffer.from(JSON.stringify(manifest) + "\n");
    await writeFile(join(directory, "diagnostic_media.json"), bytes, { mode: 0o600 });
    return { directory, expectedManifestSha256: sha(bytes), expectedAttemptId: manifest.attemptId,
      expectedProvenanceSignature: manifest.provenanceSignature, expectedArchiveSha256: manifest.archiveSha256,
      expectedSourceManifestSha256: manifest.sourceManifestSha256, expectedReferenceSha256: manifest.referenceSha256,
      expectedConversionMetadataSha256: manifest.conversionMetadataSha256, expectedNativeExecutableSha256: manifest.nativeExecutableSha256,
      expectedSourceTimes: times };
  };
  const replace = async (field: string, kind: "still" | "video", bytes: Buffer) => {
    const target = fields[field][kind]!;
    await writeFile(join(directory, target.path), bytes);
    target.sha256 = sha(bytes); target.byteSize = bytes.length;
  };
  await save();
  return { directory, manifest, save, replace };
}

describe("operator-only recorded diagnostic output proof", () => {
  it("reads eight supported contours and exactly two real AVC pictures without changing its input tree", async () => {
    const f = await fixture(), input = await f.save();
    const names = (await readdir(f.directory)).sort();
    const before = await Promise.all(names.map(async name => sha(await readFile(join(f.directory, name)))));
    const proof = await readRecordedDiagnosticProof(input);
    expect(proof).toMatchObject({ manifestSha256: input.expectedManifestSha256, frameCount: 2 });
    expect(proof.files).toHaveLength(16);
    expect(new Set(proof.files.map(row => row.field))).toEqual(new Set(Object.keys(f.manifest.fields)));
    expect(proof.files.filter(row => row.kind === "image")).toHaveLength(8);
    expect(proof.files.filter(row => row.kind === "video")).toHaveLength(8);
    for (const file of proof.files) {
      expect(file).toMatchObject({ width: 16, height: 16, frameCount: file.kind === "video" ? 2 : 1,
        durationS: file.kind === "video" ? 4 : null, mimeType: file.kind === "video" ? "video/mp4" : "image/png" });
      const bytes = await readFile(file.absolutePath);
      expect(file.sha256).toBe(sha(bytes)); expect(file.byteSize).toBe(bytes.length);
      expect(Object.isFrozen(file)).toBe(true);
    }
    expect(Object.isFrozen(proof)).toBe(true); expect(Object.isFrozen(proof.files)).toBe(true);
    expect((await readdir(f.directory)).sort()).toEqual(names);
    expect(await Promise.all(names.map(async name => sha(await readFile(join(f.directory, name)))))).toEqual(before);
  });

  it("keeps a single saved state as stills and returns no invented video duration", async () => {
    const f = await fixture([["U", "p", "k", "nut"]]);
    const proof = await readRecordedDiagnosticProof(await f.save());
    expect(proof.frameCount).toBe(1); expect(proof.files).toHaveLength(8);
    expect(proof.files.every(file => file.kind === "image" && file.frameCount === 1 && file.durationS === null)).toBe(true);
  });

  it.each([
    ["high", 14], ["high444", 15],
  ] as const)("accepts 8-bit %s AVC and measures its cropped visible dimensions", async (profile, dimension) => {
    const f = await fixture();
    await f.replace("pressure", "video", mp4Fixture(2, false, profile));
    const proof = await readRecordedDiagnosticProof(await f.save());
    expect(proof.files.find(file => file.field === "pressure" && file.kind === "video"))
      .toMatchObject({ width: dimension, height: dimension, frameCount: 2, durationS: 4 });
  });

  it.each([
    ["4:2:0 configuration", (bytes: Buffer, extension: number) => { bytes[extension] = 0xfd; }, /unsupported AVC configuration extension/],
    ["higher configuration luma depth", (bytes: Buffer, extension: number) => { bytes[extension + 1] = 0xf9; }, /unsupported AVC configuration extension/],
    ["higher configuration chroma depth", (bytes: Buffer, extension: number) => { bytes[extension + 2] = 0xf9; }, /unsupported AVC configuration extension/],
    ["separate colour planes", (bytes: Buffer) => { bytes[bytes.indexOf("avcC") + 16] |= 2; }, /unsupported AVC separate colour planes/],
    ["higher sequence depth", (bytes: Buffer) => { bytes[bytes.indexOf("avcC") + 16] &= 0xfe; }, /unsupported AVC chroma\/depth/],
    ["4:2:0 crop units", (bytes: Buffer) => {
      const sample = bytes.indexOf("avc1", bytes.indexOf("stsd")) + 4, track = bytes.indexOf("tkhd") + 4;
      bytes.writeUInt16BE(14, sample + 24); bytes.writeUInt16BE(14, sample + 26);
      bytes.writeUInt32BE(14 * 65536, track + 76); bytes.writeUInt32BE(14 * 65536, track + 80);
    }, /AVC dimensions differ from MP4 dimensions/],
  ] as const)("rejects re-pinned High 4:4:4 with %s", async (_label, mutate, reason) => {
    const f = await fixture(), bytes = mp4Fixture(2, false, "high444"), avc = bytes.indexOf("avcC");
    mutate(bytes, avc - 4 + bytes.readUInt32BE(avc - 4) - 4);
    await f.replace("pressure", "video", bytes);
    await expect(readRecordedDiagnosticProof(await f.save())).rejects.toThrow(reason);
  });

  it("conserves unavailable fields, partial saved-time availability, and recorded-vorticity precedence", async () => {
    const f = await fixture([["U", "p", "k", "vorticity", "yPlus"], ["U", "p", "yPlus"]]);
    const proof = await readRecordedDiagnosticProof(await f.save());
    expect(proof.files).toHaveLength(13);
    expect(proof.files.filter(file => file.field === "turbulent_kinetic_energy")).toMatchObject([{ kind: "image", frameCount: 1 }]);
    expect(proof.files.some(file => file.field === "turbulent_viscosity" || file.field === "yPlus")).toBe(false);
    expect(f.manifest.fields.vorticity.valueOperation).toBe("per_recorded_frame");
    expect(f.manifest.nativeFieldsWithoutImageStyle).toEqual(["yPlus"]);
  });

  it.each([
    "expectedManifestSha256", "expectedProvenanceSignature", "expectedArchiveSha256", "expectedSourceManifestSha256",
    "expectedReferenceSha256", "expectedConversionMetadataSha256", "expectedNativeExecutableSha256",
  ] as const)("authenticates the independently supplied %s", async key => {
    const f = await fixture();
    await expect(readRecordedDiagnosticProof({ ...await f.save(), [key]: sha("different independent pin") })).rejects.toThrow(/differs/);
  });

  it("requires the exact attempt ID and exact source-time spelling", async () => {
    const f = await fixture(), input = await f.save();
    await expect(readRecordedDiagnosticProof({ ...input, expectedAttemptId: "another-attempt" })).rejects.toThrow(/original-attempt/);
    await expect(readRecordedDiagnosticProof({ ...input, expectedSourceTimes: ["1.25", "2.5"] })).rejects.toThrow(/spelling/);
  });

  it.each([[], ["0"], ["2.5", "1.2500"], ["1.25", "1.2500"], ["NaN"], ["1e9999"], ["../1"]]
    .map(expectedSourceTimes => ({ expectedSourceTimes })))(
    "refuses missing, initial, repeated, reversed, or invalid exact times %j", async ({ expectedSourceTimes }) => {
      const f = await fixture();
      await expect(readRecordedDiagnosticProof({ ...await f.save(), expectedSourceTimes })).rejects.toThrow();
    });

  it.each([
    ["mean", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.temporalStatistic = "mean"; }],
    ["accepted", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.scientificAcceptance = "accepted"; }],
    ["repeated", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.playback.repeatedFrames = true; }],
    ["interpolated", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.playback.interpolatedFrames = true; }],
    ["reordered", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.frames.reverse(); }],
    ["omitted", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.frames.pop(); }],
    ["invented native time", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.frames[1].actualTime = 3; }],
    ["unsupported native field", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.frames[0].fields.push("invented"); }],
    ["unsafe converted path", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.frames[0].path = "VTK/../mean.vtu"; }],
    ["mean operation", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.fields.pressure.valueOperation = "mean"; }],
    ["wrong field identity", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.fields.pressure.still.path = "velocity_x.png"; }],
    ["oversized artifact", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.fields.pressure.still.byteSize = 128 * 1024 * 1024 + 1; }],
    ["wrong latest still", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.fields.pressure.still.sourceTime = "1.2500"; }],
    ["missing dependency", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.fields.pressure.frames[0].sourceFields = ["U"]; }],
    ["unavailable dependency", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.fields.pressure.unavailableFrames.push({ sourceTime: "2.5", actualTime: 2.5, missingSourceFields: ["p"] }); }],
    ["missing contour", (f: Awaited<ReturnType<typeof fixture>>) => { delete f.manifest.fields.pressure; }],
    ["unsupported contour", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.fields.temperature = f.manifest.fields.pressure; }],
    ["extra contour frame", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.fields.pressure.frames.push(f.manifest.fields.pressure.frames[0]); }],
    ["missing contour frame", (f: Awaited<ReturnType<typeof fixture>>) => { f.manifest.fields.pressure.frames.pop(); }],
  ] as const)("rejects re-pinned %s metadata", async (_label, mutate) => {
    const f = await fixture(); mutate(f);
    await expect(readRecordedDiagnosticProof(await f.save())).rejects.toThrow();
  });

  it("rejects duplicate JSON keys even when their spellings use JSON escapes", async () => {
    const f = await fixture(), input = await f.save();
    const bytes = Buffer.from(JSON.stringify(f.manifest).replace('"frameCount":2', '"frameCount":2,"frame\\u0043ount":2'));
    await writeFile(join(f.directory, "diagnostic_media.json"), bytes);
    await expect(readRecordedDiagnosticProof({ ...input, expectedManifestSha256: sha(bytes) })).rejects.toThrow(/duplicate JSON/);
  });

  it("rejects changed manifest and changed media before trusting their format", async () => {
    const f = await fixture(), input = await f.save();
    await writeFile(join(f.directory, "pressure.png"), Buffer.from("not a PNG"));
    await expect(readRecordedDiagnosticProof(input)).rejects.toThrow(/bytes differ/);
    await writeFile(join(f.directory, "diagnostic_media.json"), "{}");
    await expect(readRecordedDiagnosticProof(input)).rejects.toThrow(/manifest SHA-256/);
  });

  it.each([
    ["header-only", () => pngFixture().subarray(0, 33)],
    ["trailing bytes", () => Buffer.concat([pngFixture(), Buffer.from("unaccounted")])],
    ["bad CRC", () => { const bytes = pngFixture(); bytes[29] ^= 1; return bytes; }],
    ["bad filter", () => pngFixture({ filter: 5 })],
    ["oversized image", () => pngFixture({ width: 0xffffffff })],
    ["truncated deflate", () => pngFixture({ compressed: deflateSync(Buffer.alloc(1040)).subarray(0, 5) })],
    ["animated PNG", () => pngFixture({ extra: pngChunk("acTL", Buffer.concat([u32(2), u32(0)])) })],
  ] as const)("rejects a re-pinned %s PNG", async (_label, bytes) => {
    const f = await fixture(); await f.replace("pressure", "still", bytes());
    await expect(readRecordedDiagnosticProof(await f.save())).rejects.toThrow();
  });

  describe.each(["baseline", "high444"] as const)("%s MP4 rejection", profile => {
    it.each([
      ["truncated container", (bytes: Buffer) => bytes.subarray(0, -1)],
      ["extra picture", () => mp4Fixture(3, false, profile)],
      ["missing picture", () => mp4Fixture(1, false, profile)],
      ["fragmented container", (bytes: Buffer) => Buffer.concat([bytes, atom("moof", Buffer.alloc(0))])],
      ["header-only", () => atom("ftyp", Buffer.from("isom"), u32(0), Buffer.from("mp41"))],
      ["wrong dimensions", (bytes: Buffer) => { bytes.writeUInt16BE(32, bytes.indexOf("avc1", bytes.indexOf("stsd")) + 4 + 24); return bytes; }],
      ["wrong duration", (bytes: Buffer) => { bytes.writeUInt32BE(9999, bytes.indexOf("mdhd") + 4 + 16); return bytes; }],
      ["external data reference", (bytes: Buffer) => { bytes[bytes.indexOf("url ") + 7] = 0; return bytes; }],
      ["missing actual pictures", (bytes: Buffer) => { bytes[bytes.indexOf("mdat") + 8] = 6; return bytes; }],
      ["duplicate picture in one sample", () => mp4Fixture(2, true, profile)],
      ["escaped chunk", (bytes: Buffer) => { bytes.writeUInt32BE(bytes.length - 1, bytes.indexOf("stco") + 12); return bytes; }],
    ] as const)("rejects a re-pinned MP4 with %s", async (_label, mutate) => {
      const f = await fixture(); await f.replace("pressure", "video", mutate(mp4Fixture(2, false, profile)));
      await expect(readRecordedDiagnosticProof(await f.save())).rejects.toThrow();
    });
  });

  it.each([".diagnostic-media-incomplete", "unlisted.png"])("rejects incomplete or unlisted output %s", async name => {
    const f = await fixture(); await writeFile(join(f.directory, name), "unverified", { mode: 0o600 });
    await expect(readRecordedDiagnosticProof(await f.save())).rejects.toThrow(/incomplete, extra/);
  });

  it("rejects omitted files and changed private modes", async () => {
    const f = await fixture(), input = await f.save();
    await chmod(join(f.directory, "pressure.png"), 0o644);
    await expect(readRecordedDiagnosticProof(input)).rejects.toThrow(/private mode/);
    await rm(join(f.directory, "pressure.png"));
    await expect(readRecordedDiagnosticProof(input)).rejects.toThrow();
  });

  it.each(["diagnostic_media.json", "pressure.png", "pressure.mp4"])("refuses a symlink for %s", async name => {
    const f = await fixture(), input = await f.save(), source = join(f.directory, name);
    await rename(source, `${source}.original`); await symlink(`${source}.original`, source);
    await expect(readRecordedDiagnosticProof(input)).rejects.toThrow();
  });

  it("refuses symlinked root/ancestor directories and hard-linked artifacts", async () => {
    const f = await fixture(), input = await f.save(), alias = `${f.directory}-link`;
    await symlink(f.directory, alias);
    onTestFinished(() => rm(alias, { force: true }));
    await expect(readRecordedDiagnosticProof({ ...input, directory: alias })).rejects.toThrow();
    await expect(readRecordedDiagnosticProof({ ...input, directory: `${alias}/child` })).rejects.toThrow();
    await link(join(f.directory, "pressure.png"), join(f.directory, "hardlink.png"));
    await expect(readRecordedDiagnosticProof(input)).rejects.toThrow(/hard-linked/);
  });
});
