import { createHash } from "node:crypto";
import { parseEvidenceManifest } from "../src/evidence-archive-manifest";

const forceCoefficients = Buffer.from("0 0.4 0.03 0\n");
export const progressiveArchiveManifestBytes = Buffer.from(
  JSON.stringify({
    files: [
      {
        path: "forceCoeffs.dat",
        role: "force_coefficients",
        byteSize: forceCoefficients.byteLength,
        sha256: createHash("sha256").update(forceCoefficients).digest("hex"),
      },
    ],
  }),
);
export const progressiveArchiveManifestSha256 = createHash("sha256")
  .update(progressiveArchiveManifestBytes)
  .digest("hex");
export const progressiveArchiveMembers = parseEvidenceManifest(
  progressiveArchiveManifestBytes,
).memberSet;

// Isolated signed report and broker member identities for the rho pilot.
export const rhoTailFiles = [
  ["openfoam/logs/c0p05_u166/log.a0", "log", "Time = 2300"],
  ["openfoam/postProcessing/forceCoeffs1/2100/coefficient.dat", "force_coefficients", "2300 0.4 0.03 0"],
  ["openfoam/constant/numericalExecution.json", "dictionary", '{"fast_rho_tail":{"version":1,"maximum_iterations":2300}}'],
].map(([path,role,text]) => ({path,role,byteSize:Buffer.byteLength(text),sha256:createHash("sha256").update(text).digest("hex")}));
const manifest = Buffer.from(JSON.stringify({files:rhoTailFiles}));
export const rhoTailArchive = {
  bytes:manifest,sha256:createHash("sha256").update(manifest).digest("hex"),members:parseEvidenceManifest(manifest).memberSet,
};
