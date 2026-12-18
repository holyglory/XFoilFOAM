import { createHash } from "node:crypto";
import { inflateSync } from "node:zlib";
import { RetainedContourOperatorError } from "./retained-attempt-contour-error";

export const MAX_RETAINED_CONTOUR_PNG_BYTES = 10 * 1024 * 1024;
export const RETAINED_CONTOUR_PNG_DECODER = "png-static-rgba16-v1" as const;

function requirePng(condition: unknown, message: string): asserts condition {
  if (!condition) throw new RetainedContourOperatorError("png-invalid", `Original contour PNG: ${message}`);
}

const crcTable = Uint32Array.from({ length: 256 }, (_, value) => {
  for (let bit = 0; bit < 8; bit++) value = (value >>> 1) ^ ((value & 1) ? 0xedb88320 : 0);
  return value >>> 0;
});

function crc32(bytes: Buffer) {
  let crc = 0xffffffff;
  for (const byte of bytes) crc = (crc >>> 8) ^ crcTable[(crc ^ byte) & 255]!;
  return (crc ^ 0xffffffff) >>> 0;
}

function paeth(left: number, above: number, upperLeft: number) {
  const estimate = left + above - upperLeft;
  const a = Math.abs(estimate - left), b = Math.abs(estimate - above), c = Math.abs(estimate - upperLeft);
  return a <= b && a <= c ? left : b <= c ? above : upperLeft;
}

/** Decode every pixel, including Adam7 passes and all legal static PNG sample
 * depths. No image is re-encoded: the original, hash-checked bytes are uploaded.
 * Chunk CRCs, zlib completion, filters, palette indexes and the complete raster
 * must all pass; an IHDR or a successful inflate alone is not decode evidence. */
export function decodeRetainedContourPng(bytes: Buffer) {
  requirePng(bytes.length <= MAX_RETAINED_CONTOUR_PNG_BYTES && bytes.length >= 57 &&
    bytes.subarray(0, 8).equals(Buffer.from([137, 80, 78, 71, 13, 10, 26, 10])), "invalid signature or size");
  let offset = 8, depth = 0, color = -1, interlace = -1;
  let palette: Buffer | undefined, transparency: Buffer | undefined;
  let seenData = false, endedData = false, ended = false;
  const compressed: Buffer[] = [];
  while (offset < bytes.length) {
    requirePng(offset + 12 <= bytes.length, "truncated chunk");
    const length = bytes.readUInt32BE(offset);
    requirePng(length <= bytes.length - offset - 12, "truncated chunk payload");
    const type = bytes.toString("latin1", offset + 4, offset + 8);
    requirePng(/^[A-Za-z]{4}$/.test(type) && type[2] === type[2]!.toUpperCase(), "invalid chunk type");
    const data = bytes.subarray(offset + 8, offset + 8 + length);
    requirePng(crc32(bytes.subarray(offset + 4, offset + 8 + length)) === bytes.readUInt32BE(offset + 8 + length), "chunk checksum mismatch");
    requirePng(offset !== 8 || type === "IHDR", "missing first IHDR");
    if (type === "IHDR") {
      requirePng(offset === 8 && length === 13 && data.readUInt32BE(0) === 990 && data.readUInt32BE(4) === 660,
        "expected exactly 990x660");
      depth = data[8]!; color = data[9]!; interlace = data[12]!;
      const legalDepths: Record<number, readonly number[]> = { 0: [1, 2, 4, 8, 16], 2: [8, 16], 3: [1, 2, 4, 8], 4: [8, 16], 6: [8, 16] };
      requirePng(legalDepths[color]?.includes(depth) && data[10] === 0 && data[11] === 0 && (interlace === 0 || interlace === 1), "invalid encoding");
    } else if (type === "PLTE") {
      requirePng(!palette && !seenData && !transparency && color !== 0 && color !== 4 && length > 0 && length <= 768 && length % 3 === 0 &&
        (color !== 3 || length / 3 <= 2 ** depth), "invalid palette");
      palette = data;
    } else if (type === "tRNS") {
      requirePng(!transparency && !seenData && ((color === 0 && length === 2) || (color === 2 && length === 6) ||
        (color === 3 && palette && length > 0 && length <= palette.length / 3)), "invalid transparency");
      if (color === 0 || color === 2) {
        for (let i = 0; i < length; i += 2) requirePng(data.readUInt16BE(i) < 2 ** depth, "invalid transparent sample");
      }
      transparency = data;
    } else if (type === "IDAT") {
      requirePng(!endedData && (color !== 3 || palette), "invalid image data order");
      seenData = true;
      compressed.push(data);
    } else if (type === "IEND") {
      requirePng(seenData && length === 0 && offset + 12 === bytes.length, "incomplete image or trailing bytes");
      ended = true;
    } else {
      requirePng(type[0] === type[0]!.toLowerCase() && !["acTL", "fcTL", "fdAT"].includes(type), "unknown critical chunk or animated image");
    }
    if (seenData && type !== "IDAT") endedData = true;
    offset += length + 12;
  }
  requirePng(ended && compressed.length > 0, "missing complete image data");
  const channels = ({ 0: 1, 2: 3, 3: 1, 4: 2, 6: 4 } as Record<number, number>)[color]!;
  const passes = interlace === 0 ? [[0, 0, 1, 1]] :
    [[0, 0, 8, 8], [4, 0, 8, 8], [0, 4, 4, 8], [2, 0, 4, 4], [0, 2, 2, 4], [1, 0, 2, 2], [0, 1, 1, 2]];
  const layouts = passes.map(([x, y, dx, dy]) => {
    const width = Math.ceil((990 - x!) / dx!), height = Math.ceil((660 - y!) / dy!);
    return { x: x!, y: y!, dx: dx!, dy: dy!, width, height, rowBytes: Math.ceil(width * channels * depth / 8) };
  });
  const expectedSize = layouts.reduce((sum, pass) => sum + pass.height * (1 + pass.rowBytes), 0);
  const packed = Buffer.concat(compressed);
  let inflated: { buffer: Buffer; engine: { bytesWritten: number } };
  try {
    inflated = inflateSync(packed, { info: true, maxOutputLength: expectedSize }) as unknown as typeof inflated;
  } catch {
    throw new RetainedContourOperatorError("png-invalid", "Original contour PNG: compressed pixel data could not be fully decoded within its exact raster bound");
  }
  requirePng(inflated.buffer.length === expectedSize && inflated.engine.bytesWritten === packed.length, "incomplete raster or unused compressed bytes");
  const raster = Buffer.alloc(990 * 660 * 8);
  const bytesPerPixel = Math.max(1, Math.ceil(channels * depth / 8));
  const maxSample = 2 ** depth - 1;
  const expanded = (sample: number) => sample * 65535 / maxSample;
  let cursor = 0, pixels = 0;
  for (const pass of layouts) {
    let previous = Buffer.alloc(pass.rowBytes);
    for (let y = 0; y < pass.height; y++) {
      const filter = inflated.buffer[cursor++]!;
      requirePng(filter <= 4, "invalid scanline filter");
      const row = Buffer.from(inflated.buffer.subarray(cursor, cursor + pass.rowBytes));
      cursor += pass.rowBytes;
      for (let i = 0; i < row.length; i++) {
        const left = i >= bytesPerPixel ? row[i - bytesPerPixel]! : 0;
        const above = previous[i]!, upperLeft = i >= bytesPerPixel ? previous[i - bytesPerPixel]! : 0;
        const predictor = filter === 0 ? 0 : filter === 1 ? left : filter === 2 ? above : filter === 3 ?
          Math.floor((left + above) / 2) : paeth(left, above, upperLeft);
        row[i] = (row[i]! + predictor) & 255;
      }
      const sample = (index: number) => depth === 16 ? row.readUInt16BE(index * 2) : depth === 8 ? row[index]! :
        (row[Math.floor(index * depth / 8)]! >>> (8 - depth - (index * depth % 8))) & maxSample;
      for (let x = 0; x < pass.width; x++) {
        const i = x * channels;
        let r: number, g: number, b: number, a = 65535;
        if (color === 3) {
          const index = sample(i);
          requirePng(palette && index < palette.length / 3, "palette index out of range");
          r = palette[index * 3]! * 257; g = palette[index * 3 + 1]! * 257; b = palette[index * 3 + 2]! * 257;
          a = (transparency?.[index] ?? 255) * 257;
        } else if (color === 0 || color === 4) {
          r = g = b = expanded(sample(i));
          if (color === 4) a = expanded(sample(i + 1));
          else if (transparency && sample(i) === transparency.readUInt16BE(0)) a = 0;
        } else {
          r = expanded(sample(i)); g = expanded(sample(i + 1)); b = expanded(sample(i + 2));
          if (color === 6) a = expanded(sample(i + 3));
          else if (transparency && [0, 1, 2].every((c) => sample(i + c) === transparency!.readUInt16BE(c * 2))) a = 0;
        }
        const target = ((pass.y + y * pass.dy) * 990 + pass.x + x * pass.dx) * 8;
        raster.writeUInt16BE(r, target); raster.writeUInt16BE(g, target + 2);
        raster.writeUInt16BE(b, target + 4); raster.writeUInt16BE(a, target + 6);
        pixels++;
      }
      previous = row;
    }
  }
  requirePng(pixels === 990 * 660 && cursor === inflated.buffer.length, "incomplete pixel decode");
  return { decoder: RETAINED_CONTOUR_PNG_DECODER, width: 990 as const, height: 660 as const,
    pixelSha256: createHash("sha256").update(raster).digest("hex") };
}
