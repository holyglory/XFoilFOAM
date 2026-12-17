import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { lstat, open, readdir, type FileHandle } from "node:fs/promises";
import type { BigIntStats } from "node:fs";
import { isAbsolute, join, resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { inflateSync } from "node:zlib";

export type ReadRecordedDiagnosticProofInput = Readonly<{
  directory: string;
  expectedManifestSha256: string;
  expectedProvenanceSignature: string;
  expectedAttemptId: string;
  expectedArchiveSha256: string;
  expectedSourceManifestSha256: string;
  expectedReferenceSha256: string;
  expectedConversionMetadataSha256: string;
  expectedNativeExecutableSha256: string;
  expectedSourceTimes: readonly string[];
}>;

export type RecordedDiagnosticFile = Readonly<{
  absolutePath: string;
  field: string;
  kind: "image" | "video";
  mimeType: "image/png" | "video/mp4";
  sha256: string;
  byteSize: number;
  frameCount: number;
  durationS: number | null;
  width: number;
  height: number;
}>;

export type RecordedDiagnosticProof = Readonly<{
  manifestSha256: string;
  frameCount: number;
  files: ReadonlyArray<RecordedDiagnosticFile>;
}>;

// Match the existing 128 MiB media proof boundary; never allocate from an
// unchecked on-disk length or inflate an unbounded PNG. No decoder dependency
// is installed in Dockerfile.node's sweeper target.
const MAX_MEDIA_BYTES = 128 * 1024 * 1024;
const MAX_MANIFEST_BYTES = 8 * 1024 * 1024;
const MANIFEST = "diagnostic_media.json";
const NATIVE_FIELDS = new Set([
  "U", "p", "T", "rho", "k", "omega", "epsilon", "nut", "nuTilda", "alphat", "yPlus", "vorticity",
]);
// Exactly ImageField / the API's FieldId, with diagnostic_media.py's operations.
const FIELDS = {
  velocity_magnitude: { sources: ["U"], operation: "magnitude_of_recorded_velocity" },
  velocity_x: { sources: ["U"], operation: "recorded_velocity_x" },
  velocity_y: { sources: ["U"], operation: "recorded_velocity_y" },
  pressure: { sources: ["p"], operation: "recorded_scalar" },
  pressure_coefficient: { sources: ["p"], operation: "original_reference_pressure_coefficient" },
  vorticity: { sources: ["U"], operation: "curl_of_recorded_velocity" },
  turbulent_kinetic_energy: { sources: ["k"], operation: "recorded_scalar" },
  turbulent_viscosity: { sources: ["nut"], operation: "recorded_scalar" },
} as const;

function requireProof(condition: unknown, message: string): asserts condition {
  if (!condition) throw new Error(`Recorded diagnostic proof: ${message}`);
}

function digest(value: unknown): asserts value is string {
  requireProof(typeof value === "string" && /^[a-f0-9]{64}$/.test(value), "invalid explicit SHA-256 pin");
}

function object(value: unknown, label: string, keys?: readonly string[]): Record<string, unknown> {
  requireProof(value !== null && typeof value === "object" && !Array.isArray(value), `${label} must be an object`);
  const result = value as Record<string, unknown>;
  if (keys) equal(Object.keys(result).sort(), [...keys].sort(), `${label} keys differ`);
  return result;
}

function equal(actual: unknown, expected: unknown, label: string): void {
  requireProof(isDeepStrictEqual(actual, expected), label);
}

function positive(value: unknown, label: string): number {
  requireProof(typeof value === "number" && Number.isFinite(value) && value > 0, `${label} must be finite and positive`);
  return value;
}

function integer(value: unknown, label: string, minimum = 0, maximum = Number.MAX_SAFE_INTEGER): number {
  requireProof(typeof value === "number" && Number.isSafeInteger(value) && value >= minimum && value <= maximum,
    `${label} is outside its integer bounds`);
  return value;
}

function time(value: unknown): number {
  requireProof(typeof value === "string" && /^[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$/.test(value),
    "source time must be an exact positive saved directory name");
  return positive(Number(value), "source time");
}

function relativePath(value: unknown): asserts value is string {
  requireProof(typeof value === "string" && !/[\\\x00-\x1f\x7f:]/.test(value)
    && value.split("/").every(part => part.length > 0 && part !== "." && part !== ".."), "unsafe recorded path");
}

// JSON.parse alone silently accepts duplicate keys (including escaped aliases).
// Walk the grammar first, then use its standard string/number decoding.
function strictJson(bytes: Buffer): unknown {
  const text = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  let at = 0;
  const space = () => { while (/[ \t\r\n]/.test(text[at] ?? "!") && at < text.length) at++; };
  const string = (): string => {
    const start = at++;
    while (at < text.length) {
      const character = text[at++];
      if (character === "\\") at++;
      else if (character === '"') return JSON.parse(text.slice(start, at)) as string;
    }
    throw new Error("Recorded diagnostic proof: unterminated JSON string");
  };
  const value = (depth: number): void => {
    requireProof(depth <= 64, "manifest JSON is too deeply nested");
    space();
    if (text[at] === "{" || text[at] === "[") {
      const mapping = text[at++] === "{";
      const end = mapping ? "}" : "]", keys = new Set<string>();
      space();
      if (text[at] === end) { at++; return; }
      for (;;) {
        space();
        if (mapping) {
          requireProof(text[at] === '"', "invalid JSON object key");
          const key = string();
          requireProof(!keys.has(key), "duplicate JSON object key");
          keys.add(key);
          space();
          requireProof(text[at++] === ":", "invalid JSON key separator");
        }
        value(depth + 1);
        space();
        const separator = text[at++];
        if (separator === end) return;
        requireProof(separator === ",", "invalid JSON collection separator");
      }
    }
    if (text[at] === '"') { string(); return; }
    const token = /^(?:true|false|null|-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)/.exec(text.slice(at));
    requireProof(token, "invalid JSON value");
    at += token[0].length;
    const decoded: unknown = JSON.parse(token[0]);
    requireProof(typeof decoded !== "number" || Number.isFinite(decoded), "non-finite JSON number");
  };
  value(0);
  space();
  requireProof(at === text.length, "trailing JSON content");
  return JSON.parse(text) as unknown;
}

type Opened = { handle: FileHandle; before: BigIntStats; path: string };
const DIRECTORY_FLAGS = constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW;
const FILE_FLAGS = constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK;

function sameIdentity(left: BigIntStats, right: BigIntStats): boolean {
  return left.dev === right.dev && left.ino === right.ino && left.mode === right.mode
    && left.uid === right.uid && left.gid === right.gid;
}

function sameFile(left: BigIntStats, right: BigIntStats): boolean {
  return sameIdentity(left, right) && left.nlink === right.nlink && left.size === right.size
    && left.mtimeNs === right.mtimeNs && left.ctimeNs === right.ctimeNs;
}

async function trackedOpen(path: string, flags: number, opened: Opened[], observedPath = path): Promise<Opened> {
  const handle = await open(path, flags);
  try {
    const entry = { handle, before: await handle.stat({ bigint: true }), path: observedPath };
    opened.push(entry);
    return entry;
  } catch (error) {
    await handle.close();
    throw error;
  }
}

async function openDirectories(directory: string, opened: Opened[]): Promise<FileHandle> {
  // Descriptor-relative descent prevents an ancestor swap from turning final-
  // component O_NOFOLLOW into traversal elsewhere. Linux is the sweeper's
  // runtime; other platforms fail closed rather than following reparse points.
  requireProof(process.platform === "linux" && constants.O_NOFOLLOW !== 0 && constants.O_DIRECTORY !== 0,
    "descriptor-relative no-symlink verification is unavailable");
  requireProof(isAbsolute(directory) && resolve(directory) === directory && directory !== "/", "directory must be canonical and absolute");
  let path = "/", entry = await trackedOpen(path, DIRECTORY_FLAGS, opened);
  for (const part of directory.slice(1).split("/")) {
    path = join(path, part);
    entry = await trackedOpen(`/proc/self/fd/${entry.handle.fd}/${part}`, DIRECTORY_FLAGS, opened, path);
    requireProof(entry.before.isDirectory(), "path component is not a plain directory");
  }
  return entry.handle;
}

async function readFile(directory: FileHandle, name: string, limit: number, opened: Opened[]): Promise<Buffer> {
  const path = `/proc/self/fd/${directory.fd}/${name}`;
  const { handle, before } = await trackedOpen(path, FILE_FLAGS, opened);
  requireProof(before.isFile() && before.nlink === 1n && before.size > 0n && before.size <= BigInt(limit),
    "media/manifest is empty, oversized, hard-linked, or not a regular file");
  const bytes = Buffer.alloc(Number(before.size));
  let offset = 0;
  while (offset < bytes.length) {
    const { bytesRead } = await handle.read(bytes, offset, bytes.length - offset, offset);
    requireProof(bytesRead > 0, "file was truncated while reading");
    offset += bytesRead;
  }
  const extra = await handle.read(Buffer.alloc(1), 0, 1, bytes.length);
  requireProof(extra.bytesRead === 0 && sameFile(before, await handle.stat({ bigint: true })), "file changed while reading");
  return bytes;
}

const CRC_TABLE = Uint32Array.from({ length: 256 }, (_, initial) => {
  let crc = initial;
  for (let bit = 0; bit < 8; bit++) crc = (crc >>> 1) ^ ((crc & 1) ? 0xedb88320 : 0);
  return crc >>> 0;
});

function crc32(bytes: Buffer): number {
  let crc = 0xffffffff;
  for (const byte of bytes) crc = (crc >>> 8) ^ CRC_TABLE[(crc ^ byte) & 255];
  return (crc ^ 0xffffffff) >>> 0;
}

type Dimensions = { width: number; height: number };

function png(bytes: Buffer): Dimensions {
  requireProof(bytes.subarray(0, 8).equals(Buffer.from("89504e470d0a1a0a", "hex")), "invalid PNG signature");
  let at = 8, width = 0, height = 0, channels = 0, color = 0, ended = false, dataEnded = false, palette = false;
  const compressed: Buffer[] = [];
  while (at < bytes.length) {
    requireProof(bytes.length - at >= 12 && !ended, "truncated PNG or bytes after IEND");
    const length = bytes.readUInt32BE(at), end = at + 12 + length;
    requireProof(end <= bytes.length, "truncated PNG chunk");
    const type = bytes.toString("latin1", at + 4, at + 8), data = bytes.subarray(at + 8, end - 4);
    requireProof(/^[A-Za-z]{4}$/.test(type) && type[2] === type[2].toUpperCase()
      && crc32(bytes.subarray(at + 4, end - 4)) === bytes.readUInt32BE(end - 4), "PNG chunk CRC/type mismatch");
    if (at === 8) {
      requireProof(type === "IHDR" && length === 13, "PNG must begin with one IHDR");
      width = data.readUInt32BE(0); height = data.readUInt32BE(4);
      color = data[9];
      channels = ({ 0: 1, 2: 3, 4: 2, 6: 4 } as Record<number, number>)[color] ?? 0;
      requireProof(width > 0 && height > 0 && channels > 0 && data[8] === 8
        && data[10] === 0 && data[11] === 0 && data[12] === 0, "unsupported PNG dimensions, color, depth, or interlace");
    } else if (type === "IDAT") {
      requireProof(!dataEnded, "non-contiguous PNG image data");
      compressed.push(data);
    } else if (type === "PLTE") {
      requireProof(!palette && compressed.length === 0 && (color === 2 || color === 6)
        && length > 0 && length <= 768 && length % 3 === 0, "invalid PNG palette");
      palette = true;
    } else if (type === "IEND") {
      requireProof(length === 0 && compressed.length > 0, "invalid PNG IEND");
      ended = true;
    } else {
      requireProof(type !== "IHDR" && !["acTL", "fcTL", "fdAT"].includes(type)
        && type[0] === type[0].toLowerCase(), "animated or unknown critical PNG chunk");
      if (compressed.length) dataEnded = true;
    }
    at = end;
  }
  const size = height * (width * channels + 1);
  requireProof(ended && Number.isSafeInteger(size) && size > 0 && size <= MAX_MEDIA_BYTES, "incomplete or oversized decoded PNG");
  const input = Buffer.concat(compressed);
  const inflated = inflateSync(input, { maxOutputLength: size, info: true }) as unknown as {
    buffer: Buffer; engine: { bytesWritten: number };
  };
  requireProof(inflated.buffer.length === size && inflated.engine.bytesWritten === input.length, "PNG compressed data is truncated or has trailing content");
  for (let row = 0; row < height; row++) requireProof(inflated.buffer[row * (width * channels + 1)] <= 4, "invalid PNG scanline filter");
  return { width, height };
}

type Box = { type: string; data: number; end: number };

function boxes(bytes: Buffer, start: number, end: number): Box[] {
  const result: Box[] = [];
  while (start < end) {
    requireProof(end - start >= 8 && result.length < 4096, "truncated or excessive MP4 boxes");
    let size = bytes.readUInt32BE(start), header = 8;
    if (size === 1) {
      requireProof(end - start >= 16, "truncated extended MP4 box");
      const extended = bytes.readBigUInt64BE(start + 8);
      requireProof(extended <= BigInt(end - start), "MP4 box escapes its parent");
      size = Number(extended); header = 16;
    }
    // The renderer writes finite, unfragmented files, never open-ended boxes.
    requireProof(size >= header && size <= end - start, "invalid MP4 box extent");
    result.push({ type: bytes.toString("latin1", start + 4, start + 8), data: start + header, end: start + size });
    start += size;
  }
  requireProof(start === end, "MP4 boxes do not exhaust their parent");
  return result;
}

function one(children: readonly Box[], type: string): Box {
  const matches = children.filter(box => box.type === type);
  requireProof(matches.length === 1, `MP4 needs exactly one ${type}`);
  return matches[0];
}

function body(box: Box, size: number): void {
  requireProof(box.end - box.data >= size, `truncated MP4 ${box.type}`);
}

function full(bytes: Buffer, box: Box, version = 0, flags = 0): void {
  body(box, 4);
  requireProof(bytes[box.data] === version && bytes.readUIntBE(box.data + 1, 3) === flags, `unsupported MP4 ${box.type} version/flags`);
}

function clockHeader(bytes: Buffer, box: Box): { timescale: number; duration: number } {
  body(box, 4);
  const version = bytes[box.data];
  requireProof(version === 0 || version === 1, "unsupported MP4 clock version");
  full(bytes, box, version);
  body(box, version === 0 ? 20 : 32);
  const timescale = bytes.readUInt32BE(box.data + (version === 0 ? 12 : 20));
  const ticks = version === 0 ? BigInt(bytes.readUInt32BE(box.data + 16)) : bytes.readBigUInt64BE(box.data + 24);
  requireProof(timescale > 0 && ticks > 0n && ticks <= BigInt(Number.MAX_SAFE_INTEGER), "invalid MP4 timescale/duration");
  return { timescale, duration: Number(ticks) };
}

function closeNumber(actual: number, expected: number, tolerance = 0.001): boolean {
  return Number.isFinite(actual) && Number.isFinite(expected)
    && Math.abs(actual - expected) <= Math.max(tolerance, Math.abs(expected) * 1e-6);
}

class Bits {
  private at = 0;
  constructor(private readonly bytes: Buffer) {}
  read(count: number): number {
    requireProof(count >= 0 && count <= 32 && this.at + count <= this.bytes.length * 8, "truncated AVC bitstream");
    let result = 0;
    for (let bit = 0; bit < count; bit++, this.at++) result = result * 2 + ((this.bytes[this.at >>> 3] >>> (7 - (this.at & 7))) & 1);
    return result;
  }
  ue(): number {
    let zeros = 0;
    while (this.read(1) === 0) requireProof(++zeros <= 30, "unbounded AVC Exp-Golomb value");
    return 2 ** zeros - 1 + this.read(zeros);
  }
  se(): number {
    const value = this.ue();
    return value % 2 ? (value + 1) / 2 : -value / 2;
  }
}

function rbsp(nal: Buffer): Bits {
  requireProof(nal.length > 1 && (nal[0] & 0x80) === 0, "invalid AVC NAL header");
  const bytes: number[] = [];
  let zeros = 0;
  // Only parameter sets and slice headers are interpreted here. Do not copy
  // an entire (potentially large) entropy-coded picture into JS number arrays.
  for (let index = 1; index < Math.min(nal.length, 4096); index++) {
    const byte = nal[index];
    if (zeros >= 2 && byte === 3) {
      requireProof(index + 1 < nal.length && nal[index + 1] <= 3, "invalid AVC emulation prevention");
      zeros = 0;
      continue;
    }
    bytes.push(byte);
    zeros = byte === 0 ? zeros + 1 : 0;
  }
  return new Bits(Buffer.from(bytes));
}

type Sequence = Dimensions & { id: number; frameBits: number; pocBits: number; macroblocks: number; chromaFormat: number };

function sequence(nal: Buffer): Sequence {
  requireProof((nal[0] & 31) === 7, "missing AVC sequence parameter set");
  const bits = rbsp(nal), profile = bits.read(8);
  bits.read(8); bits.read(8);
  const id = bits.ue();
  requireProof(id <= 31, "invalid AVC sequence ID");
  let chromaFormat = 1;
  if ([100, 110, 122, 244, 44, 83, 86, 118, 128, 138, 139, 134, 135].includes(profile)) {
    // Native replay rendering also emits 8-bit High 4:4:4 Predictive.
    chromaFormat = bits.ue();
    requireProof(chromaFormat === 1 || (profile === 244 && chromaFormat === 3), "unsupported AVC chroma/depth");
    if (chromaFormat === 3) requireProof(bits.read(1) === 0, "unsupported AVC separate colour planes");
    requireProof(bits.ue() === 0 && bits.ue() === 0, "unsupported AVC chroma/depth");
    bits.read(1);
    if (bits.read(1)) {
      for (let list = 0; list < (chromaFormat === 3 ? 12 : 8); list++) {
        if (!bits.read(1)) continue;
        let last = 8, next = 8;
        for (let entry = 0; entry < (list < 6 ? 16 : 64); entry++) {
          if (next !== 0) next = ((last + bits.se()) % 256 + 256) % 256;
          last = next === 0 ? last : next;
        }
      }
    }
  } else requireProof([66, 77, 88].includes(profile), "unsupported AVC profile");
  const frameBits = bits.ue() + 4, poc = bits.ue();
  requireProof(frameBits <= 16 && (poc === 0 || poc === 2), "unsupported AVC frame/POC syntax");
  const pocBits = poc === 0 ? bits.ue() + 4 : 0;
  requireProof(pocBits <= 16, "invalid AVC picture order width");
  requireProof(bits.ue() <= 16, "invalid AVC reference frame count");
  bits.read(1);
  const columns = bits.ue() + 1, rows = bits.ue() + 1;
  requireProof(bits.read(1) === 1, "interlaced diagnostic AVC is unsupported");
  bits.read(1);
  let left = 0, right = 0, top = 0, bottom = 0;
  if (bits.read(1)) { left = bits.ue(); right = bits.ue(); top = bits.ue(); bottom = bits.ue(); }
  const cropUnit = chromaFormat === 3 ? 1 : 2;
  const width = columns * 16 - cropUnit * (left + right), height = rows * 16 - cropUnit * (top + bottom);
  requireProof(width > 0 && height > 0 && columns * rows * 16 * 16 * 4 <= MAX_MEDIA_BYTES,
    "invalid or oversized AVC dimensions/crop");
  return { id, frameBits, pocBits, macroblocks: columns * rows, chromaFormat, width, height };
}

type Avc = { sequence: Sequence; ppsId: number; bottomPoc: boolean };

function avcConfiguration(bytes: Buffer, box: Box): Avc {
  body(box, 7);
  let at = box.data;
  requireProof(bytes[at] === 1 && bytes[at + 4] === 0xff && bytes[at + 5] === 0xe1, "AVC configuration needs four-byte lengths and one SPS");
  const profile = bytes[at + 1];
  at += 6;
  const nal = (): Buffer => {
    requireProof(at + 2 <= box.end, "truncated AVC configuration NAL");
    const length = bytes.readUInt16BE(at); at += 2;
    requireProof(length > 1 && at + length <= box.end, "invalid AVC configuration NAL length");
    const result = bytes.subarray(at, at + length); at += length;
    return result;
  };
  const sps = nal(), selected = sequence(sps);
  requireProof(sps[1] === profile && bytes[at++] === 1, "AVC configuration needs its exact SPS/profile and one PPS");
  const pps = nal();
  requireProof((pps[0] & 31) === 8, "missing AVC picture parameter set");
  const bits = rbsp(pps), ppsId = bits.ue(), spsId = bits.ue();
  requireProof(ppsId <= 255 && spsId === selected.id, "AVC PPS refers to a different sequence");
  bits.read(1);
  const bottomPoc = bits.read(1) === 1;
  if (at < box.end) {
    requireProof([100, 110, 122, 144, 244].includes(profile) && box.end - at === 4
      && bytes[at] === (0xfc | selected.chromaFormat) && bytes[at + 1] === 0xf8 && bytes[at + 2] === 0xf8 && bytes[at + 3] === 0,
      "unsupported AVC configuration extension");
    at += 4;
  }
  requireProof(at === box.end, "trailing AVC configuration data");
  return { sequence: selected, ppsId, bottomPoc };
}

// Count actual access units, not only an asserted stsz/nb_frames value. Entropy
// decoding and source-time caption/field correspondence remain authenticated
// by the caller's pinned private proof; a table/header check cannot replace it.
function accessUnit(bytes: Buffer, start: number, end: number, avc: Avc): boolean {
  let pictures = 0, previousMb = -1, picture: string | null = null, idr = false;
  while (start < end) {
    requireProof(end - start >= 4, "truncated AVC sample length");
    const size = bytes.readUInt32BE(start); start += 4;
    requireProof(size > 1 && size <= end - start, "AVC NAL escapes its sample");
    const nal = bytes.subarray(start, start + size), type = nal[0] & 31;
    requireProof((nal[0] & 0x80) === 0 && [1, 5, 6, 9, 12].includes(type), "unsupported AVC sample NAL type");
    if (type === 1 || type === 5) {
      const bits = rbsp(nal), firstMb = bits.ue(), sliceType = bits.ue(), ppsId = bits.ue();
      requireProof(firstMb < avc.sequence.macroblocks && sliceType <= 9 && ppsId === avc.ppsId,
        "AVC slice geometry/type/field identity differs");
      const frame = bits.read(avc.sequence.frameBits), idrId = type === 5 ? bits.ue() : null;
      const poc = avc.sequence.pocBits ? bits.read(avc.sequence.pocBits) : null;
      const bottom = avc.sequence.pocBits && avc.bottomPoc ? bits.se() : null;
      const identity = JSON.stringify([type, ppsId, frame, idrId, poc, bottom]);
      if (firstMb === 0) { pictures++; picture = identity; idr = type === 5; }
      requireProof(pictures === 1 && firstMb > previousMb && identity === picture, "AVC sample repeats, omits, or mixes pictures");
      previousMb = firstMb;
    }
    start += size;
  }
  requireProof(start === end && pictures === 1, "MP4 sample does not contain exactly one AVC picture");
  return idr;
}

function mp4(bytes: Buffer, expectedFrames: number, fps: number): Dimensions & { durationS: number } {
  const top = boxes(bytes, 0, bytes.length);
  requireProof(top.every(box => ["ftyp", "free", "mdat", "moov"].includes(box.type)), "unsupported or fragmented diagnostic MP4");
  const ftyp = one(top, "ftyp"); body(ftyp, 12);
  requireProof((ftyp.end - ftyp.data) % 4 === 0, "invalid MP4 file brands");
  const brands = [bytes.toString("latin1", ftyp.data, ftyp.data + 4)];
  for (let at = ftyp.data + 8; at < ftyp.end; at += 4) brands.push(bytes.toString("latin1", at, at + 4));
  requireProof(brands.some(brand => ["isom", "iso2", "mp41", "mp42", "avc1"].includes(brand)), "not an MP4/AVC container");
  const movie = one(top, "moov"), movieBoxes = boxes(bytes, movie.data, movie.end);
  requireProof(!movieBoxes.some(box => box.type === "mvex"), "fragmented MP4 is forbidden");
  const movieClock = clockHeader(bytes, one(movieBoxes, "mvhd"));
  const track = one(movieBoxes, "trak"), trackBoxes = boxes(bytes, track.data, track.end);
  const tkhd = one(trackBoxes, "tkhd"); body(tkhd, 4);
  const trackVersion = bytes[tkhd.data];
  requireProof(trackVersion === 0 || trackVersion === 1, "unsupported MP4 track header");
  body(tkhd, trackVersion === 0 ? 84 : 96);
  const trackWidth = bytes.readUInt32BE(tkhd.data + (trackVersion === 0 ? 76 : 88)) / 65536;
  const trackHeight = bytes.readUInt32BE(tkhd.data + (trackVersion === 0 ? 80 : 92)) / 65536;
  const mdia = one(trackBoxes, "mdia"), mediaBoxes = boxes(bytes, mdia.data, mdia.end);
  const handler = one(mediaBoxes, "hdlr"); body(handler, 12);
  requireProof(bytes.toString("ascii", handler.data + 8, handler.data + 12) === "vide", "MP4 track is not video");
  const mediaClock = clockHeader(bytes, one(mediaBoxes, "mdhd"));
  const minf = one(mediaBoxes, "minf"), info = boxes(bytes, minf.data, minf.end);
  one(info, "vmhd");
  const dinf = one(info, "dinf"), dref = one(boxes(bytes, dinf.data, dinf.end), "dref");
  full(bytes, dref); body(dref, 8);
  requireProof(bytes.readUInt32BE(dref.data + 4) === 1, "MP4 needs one self-contained data reference");
  const references = boxes(bytes, dref.data + 8, dref.end), url = one(references, "url ");
  requireProof(references.length === 1 && url.end - url.data === 4, "MP4 external data references are forbidden");
  full(bytes, url, 0, 1);
  const stbl = one(info, "stbl"), tables = boxes(bytes, stbl.data, stbl.end);
  requireProof(tables.every(box => ["stsd", "stts", "stss", "ctts", "stsc", "stsz", "stco", "co64", "sdtp"].includes(box.type)),
    "unsupported MP4 sample table");
  const stsd = one(tables, "stsd"); full(bytes, stsd); body(stsd, 8);
  requireProof(bytes.readUInt32BE(stsd.data + 4) === 1, "MP4 needs exactly one sample description");
  const descriptions = boxes(bytes, stsd.data + 8, stsd.end), description = one(descriptions, "avc1");
  requireProof(descriptions.length === 1, "MP4 has non-AVC/extra sample descriptions"); body(description, 78);
  const width = bytes.readUInt16BE(description.data + 24), height = bytes.readUInt16BE(description.data + 26);
  requireProof(width > 0 && height > 0 && width * height * 4 <= MAX_MEDIA_BYTES && trackWidth === width && trackHeight === height
    && bytes.readUInt16BE(description.data + 6) === 1 && bytes.readUInt16BE(description.data + 40) === 1,
    "MP4 dimensions or sample data reference differ");
  const avc = avcConfiguration(bytes, one(boxes(bytes, description.data + 78, description.end), "avcC"));
  requireProof(avc.sequence.width === width && avc.sequence.height === height, "AVC dimensions differ from MP4 dimensions");
  const stsz = one(tables, "stsz"); full(bytes, stsz); body(stsz, 12);
  const commonSize = bytes.readUInt32BE(stsz.data + 4), count = bytes.readUInt32BE(stsz.data + 8);
  requireProof(count === expectedFrames && stsz.end - stsz.data === 12 + (commonSize ? 0 : count * 4)
    && count <= bytes.length, "MP4 sample count differs from the exact recorded sequence");
  const sizes = Array.from({ length: count }, (_, index) => commonSize || bytes.readUInt32BE(stsz.data + 12 + index * 4));
  requireProof(sizes.every(size => size > 4), "empty or truncated AVC samples");
  const stts = one(tables, "stts"); full(bytes, stts); body(stts, 8);
  const timingEntries = bytes.readUInt32BE(stts.data + 4);
  requireProof(timingEntries > 0 && stts.end - stts.data === 8 + timingEntries * 8, "invalid MP4 timing table");
  const decodeTimes: number[] = [];
  let ticks = 0;
  for (let at = stts.data + 8; at < stts.end; at += 8) {
    const entries = bytes.readUInt32BE(at), delta = bytes.readUInt32BE(at + 4);
    requireProof(entries > 0 && entries <= count - decodeTimes.length && delta > 0
      && closeNumber(mediaClock.timescale / delta, fps, 0), "MP4 omitted, duplicated, or resampled frame timing");
    for (let index = 0; index < entries; index++) { decodeTimes.push(ticks); ticks += delta; }
  }
  const durationS = ticks / mediaClock.timescale;
  requireProof(decodeTimes.length === count && Number.isSafeInteger(ticks) && ticks === mediaClock.duration
    && closeNumber(durationS, count / fps) && closeNumber(movieClock.duration / movieClock.timescale, durationS, Math.max(0.001, 1 / movieClock.timescale)),
    "MP4 duration differs from exact saved-frame playback");
  const compositions = tables.filter(box => box.type === "ctts");
  requireProof(compositions.length <= 1, "repeated MP4 composition table");
  if (compositions.length) {
    const ctts = compositions[0]; body(ctts, 8);
    const version = bytes[ctts.data]; requireProof(version === 0 || version === 1, "invalid MP4 composition version");
    full(bytes, ctts, version);
    const entries = bytes.readUInt32BE(ctts.data + 4);
    requireProof(ctts.end - ctts.data === 8 + entries * 8, "invalid MP4 composition table");
    let frame = 0;
    for (let at = ctts.data + 8; at < ctts.end; at += 8) {
      const run = bytes.readUInt32BE(at), offset = version ? bytes.readInt32BE(at + 4) : bytes.readUInt32BE(at + 4);
      requireProof(run > 0 && run <= count - frame, "MP4 composition frame count differs");
      for (let index = 0; index < run; index++) decodeTimes[frame++] += offset;
    }
    requireProof(frame === count, "MP4 composition omitted frames");
  }
  const presentationTimes = [...decodeTimes].sort((a, b) => a - b);
  for (let index = 1; index < count; index++) requireProof(presentationTimes[index] > presentationTimes[index - 1]
    && closeNumber(mediaClock.timescale / (presentationTimes[index] - presentationTimes[index - 1]), fps, 0),
    "MP4 repeats or reorders presentation instants");
  const stsc = one(tables, "stsc"); full(bytes, stsc); body(stsc, 8);
  const runs = bytes.readUInt32BE(stsc.data + 4);
  requireProof(runs > 0 && stsc.end - stsc.data === 8 + runs * 12, "invalid MP4 sample/chunk table");
  const chunks = tables.filter(box => box.type === "stco" || box.type === "co64");
  requireProof(chunks.length === 1, "MP4 needs one chunk offset table");
  const offsets = chunks[0]; full(bytes, offsets); body(offsets, 8);
  const chunkCount = bytes.readUInt32BE(offsets.data + 4), offsetWidth = offsets.type === "stco" ? 4 : 8;
  requireProof(chunkCount > 0 && chunkCount <= count && offsets.end - offsets.data === 8 + chunkCount * offsetWidth, "invalid MP4 chunk offsets");
  const mapping = Array.from({ length: runs }, (_, index) => {
    const at = stsc.data + 8 + index * 12;
    return { first: bytes.readUInt32BE(at), samples: bytes.readUInt32BE(at + 4), description: bytes.readUInt32BE(at + 8) };
  });
  requireProof(mapping[0].first === 1 && mapping.every((run, index) => run.first <= chunkCount && run.samples > 0
    && run.description === 1 && (index === 0 || run.first > mapping[index - 1].first)), "MP4 chunk ownership/description differs");
  const mdats = top.filter(box => box.type === "mdat");
  requireProof(mdats.length > 0, "MP4 has no media bytes");
  const ranges: Array<{ start: number; end: number }> = [], sync = new Set<number>();
  let sample = 0, run = 0;
  for (let chunk = 1; chunk <= chunkCount; chunk++) {
    while (run + 1 < mapping.length && mapping[run + 1].first <= chunk) run++;
    const at = offsets.data + 8 + (chunk - 1) * offsetWidth;
    const raw = offsetWidth === 4 ? BigInt(bytes.readUInt32BE(at)) : bytes.readBigUInt64BE(at);
    requireProof(raw <= BigInt(bytes.length), "MP4 chunk offset escapes the file");
    let position = Number(raw);
    for (let index = 0; index < mapping[run].samples; index++) {
      requireProof(sample < count, "MP4 chunks invent samples");
      const end = position + sizes[sample];
      requireProof(mdats.some(box => position >= box.data && end <= box.end), "MP4 sample escapes actual media bytes");
      if (accessUnit(bytes, position, end, avc)) sync.add(sample + 1);
      ranges.push({ start: position, end }); position = end; sample++;
    }
  }
  requireProof(sample === count && sync.has(1), "MP4 omits samples or its initial keyframe");
  ranges.sort((a, b) => a.start - b.start);
  let range = 0;
  for (const mdat of mdats) {
    let position = mdat.data;
    while (range < ranges.length && ranges[range].start < mdat.end) {
      requireProof(ranges[range].start === position, "MP4 media samples overlap or conceal extra frame bytes");
      position = ranges[range++].end;
    }
    requireProof(position === mdat.end, "MP4 has unaccounted/truncated media bytes");
  }
  requireProof(range === ranges.length, "MP4 media sample ranges differ");
  const syncTables = tables.filter(box => box.type === "stss");
  requireProof(syncTables.length <= 1, "repeated MP4 sync table");
  if (syncTables.length) {
    const stss = syncTables[0]; full(bytes, stss); body(stss, 8);
    const entries = bytes.readUInt32BE(stss.data + 4);
    requireProof(stss.end - stss.data === 8 + entries * 4, "invalid MP4 sync table");
    equal(Array.from({ length: entries }, (_, index) => bytes.readUInt32BE(stss.data + 8 + index * 4)),
      [...sync], "MP4 keyframe table differs from actual AVC access units");
  } else requireProof(sync.size === count, "MP4 omits its non-keyframe distinction");
  return { width, height, durationS };
}

/**
 * Read-only, operator-invoked preflight. The caller must obtain every expected
 * pin from the private authenticated conversion/render proof, never from this
 * directory itself. That proof covers full native conversion and H.264 decode;
 * this reader independently checks bounded PNG bytes and AVC/MP4 sample tables
 * and access units. It is not a CFD acceptance or temporal-mean verifier.
 * Returned paths are snapshots, not storage leases: promotion must verify the
 * same byte identities when consuming them. No view handler should call this.
 */
export async function readRecordedDiagnosticProof(input: ReadRecordedDiagnosticProofInput): Promise<RecordedDiagnosticProof> {
  const { directory: directoryPath, expectedManifestSha256, expectedAttemptId } = input;
  const pins = {
    provenanceSignature: input.expectedProvenanceSignature,
    archiveSha256: input.expectedArchiveSha256,
    sourceManifestSha256: input.expectedSourceManifestSha256,
    referenceSha256: input.expectedReferenceSha256,
    conversionMetadataSha256: input.expectedConversionMetadataSha256,
    nativeExecutableSha256: input.expectedNativeExecutableSha256,
  };
  digest(expectedManifestSha256);
  for (const pin of Object.values(pins)) digest(pin);
  requireProof(typeof expectedAttemptId === "string" && expectedAttemptId.trim() === expectedAttemptId
    && expectedAttemptId.length > 0 && !/[\x00-\x1f\x7f]/.test(expectedAttemptId), "invalid original attempt ID");
  requireProof(Array.isArray(input.expectedSourceTimes) && input.expectedSourceTimes.length > 0, "explicit source times are required");
  let previous = 0;
  const selectedTimes = [...input.expectedSourceTimes];
  for (const sourceTime of selectedTimes) {
    const actual = time(sourceTime);
    requireProof(actual > previous, "source times repeat or are not chronological");
    previous = actual;
  }
  const directories: Opened[] = [], opened: Opened[] = [];
  try {
    const directory = await openDirectories(directoryPath, directories);
    const bytes = await readFile(directory, MANIFEST, MAX_MANIFEST_BYTES, opened);
    const manifestSha256 = createHash("sha256").update(bytes).digest("hex");
    equal(manifestSha256, expectedManifestSha256, "manifest SHA-256 differs from the explicit pin");
    const manifest = object(strictJson(bytes), "manifest", [
      "schemaVersion", "kind", "scientificAcceptance", "temporalStatistic", "attemptId", ...Object.keys(pins),
      "reference", "geometrySha256", "initialOwner", "frameCount", "frames", "playback", "fields", "unavailableFields", "nativeFieldsWithoutImageStyle",
    ]);
    equal([manifest.schemaVersion, manifest.kind, manifest.scientificAcceptance, manifest.temporalStatistic, manifest.attemptId],
      [1, "recorded-time-diagnostic-media", "not_assessed", "none", expectedAttemptId], "manifest is not exact original-attempt diagnostic media");
    for (const [key, pin] of Object.entries(pins)) equal(manifest[key], pin, `${key} differs from the explicit pin`);
    digest(manifest.geometrySha256);
    const reference = object(manifest.reference, "reference", ["schemaVersion", "setupSha256", "chord", "freestreamSpeed", "reportedCoefficients"]);
    equal(reference.schemaVersion, 1, "unsupported reference schema");
    digest(reference.setupSha256);
    positive(reference.chord, "reference chord"); positive(reference.freestreamSpeed, "reference speed");
    if (reference.reportedCoefficients !== null) {
      const coefficients = object(reference.reportedCoefficients, "reported coefficients");
      requireProof(Object.keys(coefficients).length > 0 && Object.entries(coefficients).every(([key, value]) =>
        ["cl", "cd", "cm"].includes(key) && typeof value === "number" && Number.isFinite(value)), "invalid original-attempt coefficients");
    }
    const owner = object(manifest.initialOwner, "initial owner", ["uid", "gid"]);
    integer(owner.uid, "owner uid"); integer(owner.gid, "owner gid");
    const frameCount = integer(manifest.frameCount, "frame count", 1);
    requireProof(frameCount === selectedTimes.length && Array.isArray(manifest.frames) && manifest.frames.length === frameCount,
      "manifest omitted or invented recorded frames");
    const paths = new Set<string>();
    const frames = manifest.frames.map((value, index) => {
      const frame = object(value, "recorded frame", ["sourceTime", "actualTime", "path", "byteSize", "sha256", "fields"]);
      equal(frame.sourceTime, selectedTimes[index], "recorded time spelling/order differs from the exact selected times");
      equal(frame.actualTime, time(frame.sourceTime), "recorded time and native physical time differ");
      relativePath(frame.path);
      requireProof(frame.path.startsWith("VTK/") && frame.path.endsWith(".vtu") && !paths.has(frame.path), "repeated or non-native converted frame path");
      paths.add(frame.path);
      integer(frame.byteSize, "converted frame bytes", 1); digest(frame.sha256);
      requireProof(Array.isArray(frame.fields) && frame.fields.length > 0
        && frame.fields.every((name: unknown) => typeof name === "string" && NATIVE_FIELDS.has(name))
        && new Set(frame.fields).size === frame.fields.length, "unsupported or repeated native fields");
      return { sourceTime: frame.sourceTime as string, actualTime: frame.actualTime as number, fields: frame.fields as string[] };
    });
    const playback = object(manifest.playback, "playback", ["fps", "secondsPerFrame", "timing", "repeatedFrames", "interpolatedFrames"]);
    const fps = positive(playback.fps, "playback fps");
    equal(positive(playback.secondsPerFrame, "playback hold time"), 1 / fps, "playback hold time differs");
    equal([playback.timing, playback.repeatedFrames, playback.interpolatedFrames],
      ["uniform_hold_with_exact_source_time_captions", false, false], "repeated/interpolated/physical-time playback is forbidden");
    const fields = object(manifest.fields, "fields"), unavailable = object(manifest.unavailableFields, "unavailable fields");
    const expectedFields: string[] = [], expectedUnavailable: Record<string, unknown> = {}, used = new Set<string>();
    const expectedNames = [MANIFEST], files: RecordedDiagnosticFile[] = [];
    for (const [field, specification] of Object.entries(FIELDS)) {
      const available: Array<{ sourceTime: string; actualTime: number; sourceFields: string[]; valueOperation: string }> = [];
      const missing: Array<{ sourceTime: string; actualTime: number; missingSourceFields: string[] }> = [];
      for (const frame of frames) {
        const source = field === "vorticity" && frame.fields.includes("vorticity")
          ? { sources: ["vorticity"], operation: "recorded_vector_z" } : specification;
        const absent = source.sources.filter(name => !frame.fields.includes(name)).sort();
        const instant = { sourceTime: frame.sourceTime, actualTime: frame.actualTime };
        if (absent.length) missing.push({ ...instant, missingSourceFields: absent });
        else available.push({ ...instant, sourceFields: [...source.sources], valueOperation: source.operation });
      }
      if (!available.length) {
        expectedUnavailable[field] = { missingSourceFields: [...new Set(missing.flatMap(row => row.missingSourceFields))].sort(), frames: missing };
        continue;
      }
      expectedFields.push(field);
      const sourceFields = [...new Set(available.flatMap(row => row.sourceFields))].sort();
      sourceFields.forEach(name => used.add(name));
      const operations = [...new Set(available.map(row => row.valueOperation))];
      const row = object(fields[field], field, ["sourceFields", "valueOperation", "frames", "unavailableFrames", "still", "video",
        ...(available.length === 1 ? ["videoUnavailableReason"] : [])]);
      equal(row.sourceFields, sourceFields, `${field} source field identity differs`);
      equal(row.valueOperation, operations.length === 1 ? operations[0] : "per_recorded_frame", `${field} value operation differs`);
      equal(row.frames, available, `${field} reordered, omitted, or invented frames/dependencies`);
      equal(row.unavailableFrames, missing, `${field} conceals unavailable recorded fields`);
      if (available.length === 1) {
        equal(row.video, null, "one saved state must never become a repeated-frame video");
        equal(row.videoUnavailableReason, "fewer_than_two_distinct_recorded_times", "single-state video availability differs");
      }
      for (const kind of (available.length >= 2 ? ["image", "video"] : ["image"]) as Array<"image" | "video">) {
        const still = kind === "image", name = `${field}.${still ? "png" : "mp4"}`;
        const artifact = object(row[still ? "still" : "video"], name,
          ["path", "mimeType", "byteSize", "sha256", "frameCount", ...(still ? ["sourceTime", "actualTime"] : [])]);
        const mimeType = still ? "image/png" : "video/mp4";
        equal(artifact.path, name, "media path does not belong to its exact field/kind");
        equal(artifact.mimeType, mimeType, "media MIME type differs from its field/kind");
        const count = still ? 1 : available.length;
        equal(artifact.frameCount, count, "artifact omitted or invented recorded frames");
        const byteSize = integer(artifact.byteSize, "artifact byte size", 1, MAX_MEDIA_BYTES);
        digest(artifact.sha256);
        if (still) {
          equal(artifact.sourceTime, available[available.length - 1].sourceTime, "still does not show the latest available recorded time");
          equal(artifact.actualTime, available[available.length - 1].actualTime, "still native time differs");
        }
        const contents = await readFile(directory, name, MAX_MEDIA_BYTES, opened);
        const sha256 = createHash("sha256").update(contents).digest("hex");
        requireProof(contents.length === byteSize && sha256 === artifact.sha256, "artifact bytes differ from the pinned manifest");
        const dimensions = still ? { ...png(contents), durationS: null } : mp4(contents, count, fps);
        expectedNames.push(name);
        files.push(Object.freeze({ absolutePath: join(directoryPath, name), field, kind, mimeType, sha256,
          byteSize, frameCount: count, ...dimensions }));
      }
    }
    requireProof(files.length > 0, "no supported diagnostic field is available");
    equal(Object.keys(fields).sort(), expectedFields.sort(), "field availability omits or invents a supported contour");
    equal(unavailable, expectedUnavailable, "unavailable field accounting differs from recorded snapshots");
    equal(manifest.nativeFieldsWithoutImageStyle,
      [...new Set(frames.flatMap(frame => frame.fields))].filter(name => !used.has(name)).sort(), "unused native field accounting differs");
    equal((await readdir(`/proc/self/fd/${directory.fd}`)).sort(), expectedNames.sort(), "incomplete, extra, or omitted media output");
    const output = directories[directories.length - 1].before;
    requireProof(output.uid === BigInt(owner.uid as number) && output.gid === BigInt(owner.gid as number), "output directory owner differs");
    for (const entry of opened) {
      requireProof(entry.before.uid === output.uid && entry.before.gid === output.gid && (entry.before.mode & 0o777n) === 0o600n,
        "manifest/artifact owner or private mode differs");
      requireProof(sameFile(entry.before, await entry.handle.stat({ bigint: true }))
        && sameFile(entry.before, await lstat(entry.path, { bigint: true })), "manifest/artifact identity changed during proof");
    }
    for (const entry of directories) {
      requireProof(sameIdentity(entry.before, await entry.handle.stat({ bigint: true }))
        && sameIdentity(entry.before, await lstat(entry.path, { bigint: true })), "directory identity changed during proof");
    }
    requireProof(sameFile(output, await directory.stat({ bigint: true })), "output directory changed during proof");
    return Object.freeze({ manifestSha256, frameCount, files: Object.freeze(files) });
  } finally {
    // Close all handles, including on malformed input. Closing one failed
    // descriptor must not leave the remaining read-only descriptors open.
    await Promise.allSettled([...opened, ...directories].reverse().map(entry => entry.handle.close()));
  }
}
