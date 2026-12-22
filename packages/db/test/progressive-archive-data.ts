import { createHash } from "node:crypto";
import type { PolarPoint } from "../../engine-client/src/types";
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

// Final physical dictionaries from the two steady OpenFOAM generators.
export function archivedMomentumDictionary(solver: {
  flow_solver_family?: unknown;
  momentum_scheme?: unknown;
}, mismatch = false) {
  if (!["simpleFoam", "rhoSimpleFoam"].includes(String(solver.flow_solver_family)) ||
      !["upwind", "linearUpwind"].includes(String(solver.momentum_scheme)))
    throw new Error("Expected a complete steady SIMPLE request");
  const rho = solver.flow_solver_family === "rhoSimpleFoam";
  const first = (solver.momentum_scheme === "upwind") !== mismatch;
  const [sha256, byteSize] = rho
    ? first ? ["9e0f41ea07301e17a2d3b29473a31acacda9dd764aa01bb93b36362d8cd59256", 1610] as const
            : ["167be2b16c6ae8830a357a20a0f4e760b6192f94e516f1fdb99cc23f40fd552c", 1666] as const
    : first ? ["2f372f6296f60f1ad91e242fac0402af1f5d8ef36b7c235588a262b6d9763cde", 1372] as const
            : ["134ada53a61513d991946f7e548e1de8c8bf82e8ec3a14bea0367d39737b145e", 1386] as const;
  return { path: "openfoam/system/fvSchemes", role: "dictionary", sha256, byteSize };
}

// Only the accepted steady journeys opt in. Bind the real generator witness
// before signing the point, then carry these exact bytes through every replay.
export function bindSteadyArchive(point: PolarPoint, solver: Parameters<typeof archivedMomentumDictionary>[0]) {
  if (point.fidelity !== "rans" || point.unsteady || (point.method_key != null && point.method_key !== "openfoam.rans"))
    throw new Error("Expected an exact steady RANS point");
  const [manifest] = point.evidence_artifacts ?? [];
  if (point.evidence_artifacts?.length !== 1 || manifest.kind !== "manifest" ||
      manifest.sha256 !== progressiveArchiveManifestSha256 ||
      manifest.byte_size !== progressiveArchiveManifestBytes.byteLength)
    throw new Error("Expected the original reported force manifest before binding the physical scheme");
  const files = [...parseEvidenceManifest(progressiveArchiveManifestBytes).bundled, archivedMomentumDictionary(solver)];
  const manifestBytes = Buffer.from(JSON.stringify({ files }));
  const manifestSha256 = createHash("sha256").update(manifestBytes).digest("hex");
  point.method_key = "openfoam.rans";
  point.evidence_artifacts = [{ ...manifest, sha256: manifestSha256, byte_size: manifestBytes.byteLength }];
  return { manifestBytes, manifestSha256, memberSet: parseEvidenceManifest(manifestBytes).memberSet };
}
export type SteadyArchive = ReturnType<typeof bindSteadyArchive>;
