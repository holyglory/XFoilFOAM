import { spawn, execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import type { LegacyCheckpointLiveRequest, LegacyCheckpointLiveLease } from "./progressive-legacy-checkpoint-rearm";

const exec = promisify(execFile);
const relative = "scripts/deploy/hz-restore-ordinary-original.py";
const root = fileURLToPath(new URL("../../../", import.meta.url));
const script = fileURLToPath(new URL("../../../" + relative, import.meta.url));
const authorityRelative = "scripts/deploy/hz-ordinary-original-authority.mjs";
const authorityPath = fileURLToPath(new URL("../../../" + authorityRelative, import.meta.url));

/** Fixed versioned operator, existing SSH host authentication. No arbitrary
 * command or cached output can be supplied by a recovery JSON document. The
 * partner verifier holds its native/deployment locks until release is acked. */
export async function verifyLegacyCheckpointLive(request: LegacyCheckpointLiveRequest): Promise<LegacyCheckpointLiveLease> {
  const [working, committed] = await Promise.all([
    readFile(script), exec("git", ["-C", root, "show", "HEAD:" + relative], { encoding: "buffer", maxBuffer: 1024*1024,
      env: { ...process.env, GIT_OPTIONAL_LOCKS: "0" } }),
  ]);
  if (!working.equals(committed.stdout)) throw new Error("Live checkpoint verifier differs from its committed canonical source");
  const [authority, committedAuthority] = await Promise.all([
    readFile(authorityPath), exec("git", ["-C", root, "show", "HEAD:" + authorityRelative], { encoding: "buffer", maxBuffer: 1024*1024,
      env: { ...process.env, GIT_OPTIONAL_LOCKS: "0" } }),
  ]);
  if (!authority.equals(committedAuthority.stdout)) throw new Error("Ordinary checkpoint authority differs from its committed canonical source");
  const sha = (data: Buffer) => createHash("sha256").update(data).digest("hex");
  const child = spawn("python3", ["-IB", script, "prove-local", "--request-stdin",
    "--source-sha256", sha(working), "--authority-sha256", sha(authority)], {
    cwd: root, stdio: ["pipe", "pipe", "pipe"], env: { ...process.env, PYTHONDONTWRITEBYTECODE: "1" },
  });
  let output = "", bytes = 0, delivered = false;
  let resolveProof!: (value: unknown) => void, rejectProof!: (error: Error) => void;
  const proof = new Promise<unknown>((resolve,reject) => {resolveProof=resolve;rejectProof=reject;});
  let resolveExit!: (code: number | null) => void;
  const exited = new Promise<number|null>(resolve => {resolveExit=resolve;});
  const failure = (message: string) => {
    rejectProof(new Error(message));
    child.stdin.destroy();child.kill("SIGTERM");
  };
  const timer = setTimeout(() => failure("Live checkpoint proof deadline elapsed"), 10*60*1000);
  child.on("error", error => {rejectProof(error);resolveExit(null);});
  child.on("close", code => {
    clearTimeout(timer);resolveExit(code);
    if (!delivered) rejectProof(new Error("Authenticated live checkpoint verifier exited without its proof"));
  });
  child.stderr.on("data", () => { /* Keep secrets and transport details out of results. */ });
  child.stdin.on("error", () => failure("Live checkpoint verifier input lease closed"));
  child.stdout.setEncoding("utf8");
  child.stdout.on("data", (chunk: string) => {
    bytes += Buffer.byteLength(chunk,"utf8");
    if(bytes>65536){failure("Live checkpoint proof exceeds 64 KiB");return;}
    output += chunk;
    const newline=output.indexOf("\n");
    if(!delivered && newline>=0){
      try{const parsed=JSON.parse(output.slice(0,newline));delivered=true;resolveProof(parsed);}
      catch{failure("Live checkpoint verifier returned malformed JSON");}
    }
  });
  child.stdin.write(JSON.stringify(request)+"\n");
  try {
    const value = await proof;
    if(child.exitCode!==null || child.killed) throw new Error("Live checkpoint proof has no retained native lock lease");
    let released=false;
    return {proof:value,assertActive:()=>{
      if(released || child.exitCode!==null || child.killed || child.stdin.destroyed)
        throw new Error("Authenticated source/deployment proof lock lease was lost");
    },release:async outcome=>{
      if(released)return;
      released=true;
      child.stdin.end(JSON.stringify({kind:"legacy-checkpoint-proof-release-v1",nonce:request.nonce,outcome})+"\n");
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        const code=await Promise.race([exited,new Promise<never>((_,reject)=>{timer=setTimeout(()=>{
          child.kill("SIGTERM");reject(new Error("Live checkpoint proof lock release timed out"));},30_000);})]);
        if(code!==0)throw new Error("Authenticated live checkpoint verifier did not acknowledge lock release");
      } finally {clearTimeout(timer);}
    }};
  } catch(error) {
    child.stdin.destroy();child.kill("SIGTERM");await exited;throw error;
  }
}
