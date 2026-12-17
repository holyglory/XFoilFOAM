/** Local, bounded reads only. Nothing here downloads, renders or rewrites evidence. */
import { createHash } from "node:crypto";
import { constants, type Stats } from "node:fs";
import { lstat, open, realpath } from "node:fs/promises";
import { dirname, isAbsolute, join, parse, resolve } from "node:path";
import { TextDecoder } from "node:util";
import { RetainedContourOperatorError, parseRetainedContourOperatorJson } from "./retained-attempt-contour-error";

export const MAX_RETAINED_CONTOUR_EXPORT_JSON_BYTES = 160 * 1024;
export const retainedContourExportSha256 = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");

export function requireRetainedContourExport(value: unknown, message: string): asserts value {
  if (!value) throw new RetainedContourOperatorError("inventory-conflict", `Retained contour export: ${message}`);
}

export function retainedContourExportFileVersion(info: Stats) {
  return [info.dev, info.ino, info.size, info.mtimeMs, info.ctimeMs].join(":");
}

/** Resolve every component without accepting a symlink, including parent paths.
 * Output directories additionally belong to this operator and exclude other users. */
async function checkedDirectory(path: string, privateDirectory = false) {
  requireRetainedContourExport(isAbsolute(path) && resolve(path) === path, "requires an exact absolute local directory");
  let current = parse(path).root;
  for (const part of path.slice(current.length).split("/").filter(Boolean)) {
    current = join(current, part);
    const info = await lstat(current);
    requireRetainedContourExport(info.isDirectory() && !info.isSymbolicLink() && await realpath(current) === current,
      "local directory must not redirect");
  }
  const info = await lstat(path);
  if (privateDirectory) requireRetainedContourExport(typeof process.geteuid === "function" &&
    info.uid === process.geteuid() && (info.mode & 0o077) === 0, "inventory directory must be operator-owned and private");
  return info;
}

export async function retainedContourExportSourceRoot(root: string) {
  await checkedDirectory(root);
  return root;
}

/** Bounded no-follow read, stable descriptor and path, complete byte identity.
 * The expected digest comes from stored source data, never a CLI digest flag. */
export async function readRetainedContourExportFile(path: string, maximum: number,
  expected?: { sha256: string; byteSize: number }, signal?: AbortSignal, privateFile = false) {
  signal?.throwIfAborted();
  requireRetainedContourExport(isAbsolute(path) && resolve(path) === path, "requires an exact absolute local file");
  await checkedDirectory(dirname(path), privateFile);
  const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const before = await handle.stat();
    requireRetainedContourExport(before.isFile() && before.size > 0 && before.size <= maximum &&
      (!privateFile || (typeof process.geteuid === "function" && before.uid === process.geteuid() &&
        before.nlink === 1 && (before.mode & 0o077) === 0)),
    "source must be one bounded regular file with the required ownership");
    if (expected) requireRetainedContourExport(/^[a-f0-9]{64}$/.test(expected.sha256) &&
      Number.isSafeInteger(expected.byteSize) && expected.byteSize > 0 && before.size === expected.byteSize,
    "source differs from its stored byte size");
    const bytes = Buffer.alloc(before.size + 1);
    let size = 0;
    while (size < bytes.length) {
      signal?.throwIfAborted();
      const read = await handle.read(bytes, size, bytes.length - size, size);
      if (read.bytesRead === 0) break;
      size += read.bytesRead;
    }
    const after = await handle.stat(), current = await lstat(path);
    requireRetainedContourExport(size === before.size && retainedContourExportFileVersion(before) === retainedContourExportFileVersion(after) &&
      retainedContourExportFileVersion(after) === retainedContourExportFileVersion(current) && !current.isSymbolicLink() &&
      await realpath(path) === path, "source path or bytes changed during the read");
    const content = bytes.subarray(0, size);
    if (expected) requireRetainedContourExport(retainedContourExportSha256(content) === expected.sha256, "source checksum differs from its stored checksum");
    return content;
  } finally { await handle.close(); }
}

export async function readRetainedContourExportOriginal(root: string, relative: string, maximum: number,
  expected: { sha256: string; byteSize: number }, signal?: AbortSignal) {
  requireRetainedContourExport(typeof relative === "string" && /^[A-Za-z0-9_./-]+$/.test(relative) &&
    relative.split("/").every(part => part !== "" && part !== "." && part !== ".."), "unsafe original evidence path");
  return readRetainedContourExportFile(join(root, relative), maximum, expected, signal);
}

export function parseRetainedContourExportJson(bytes: Buffer) {
  return parseRetainedContourOperatorJson(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
}

/** Never overwrite an earlier preview. No image bytes or credentials enter this file. */
export async function writeRetainedContourExportInventory(path: string, inventory: unknown, signal?: AbortSignal) {
  signal?.throwIfAborted();
  requireRetainedContourExport(isAbsolute(path) && resolve(path) === path, "inventory needs an exact absolute output path");
  const parent = await checkedDirectory(dirname(path), true);
  const bytes = Buffer.from(JSON.stringify(inventory) + "\n");
  requireRetainedContourExport(bytes.length <= MAX_RETAINED_CONTOUR_EXPORT_JSON_BYTES, "inventory exceeds its bound");
  const handle = await open(path, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600);
  try {
    const info = await handle.stat();
    requireRetainedContourExport(info.isFile() && info.nlink === 1 && typeof process.geteuid === "function" &&
      info.uid === process.geteuid() && (info.mode & 0o077) === 0, "new inventory is not operator-owned and private");
    await handle.writeFile(bytes);
    await handle.sync();
    const current = await lstat(path), parentAfter = await checkedDirectory(dirname(path), true);
    requireRetainedContourExport(current.ino === info.ino && current.dev === info.dev && !current.isSymbolicLink() &&
      current.nlink === 1 && current.size === bytes.length && parentAfter.ino === parent.ino && parentAfter.dev === parent.dev,
    "inventory path changed while writing");
  } finally { await handle.close(); }
}
