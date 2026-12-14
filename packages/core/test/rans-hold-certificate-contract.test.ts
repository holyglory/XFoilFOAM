import { describe, expect, it } from "vitest";

import {
  AMBIGUOUS_RANS_FORCE_GENERATION_REASON,
  classifyPolarEvidence,
  hasAmbiguousRansForceGeneration,
  type PolarEvidencePoint,
} from "../src/polar-fit";

function channel(mean: number, span: number) {
  const min_value = mean - span / 2;
  const max_value = mean + span / 2;
  return {
    mean,
    min_value,
    max_value,
    peak_to_peak: max_value - min_value,
    relative_spread: (max_value - min_value) / (Math.abs(mean) + 1e-3),
  };
}

function holdCertificate() {
  return {
    reducer_version: "rans-hold-v1",
    sample_count: 200,
    required_sample_count: 200,
    start_iteration: 801,
    end_iteration: 1000,
    relative_tolerance: 0.002,
    absolute_floor: 1e-3,
    certified: true,
    cl: channel(0.62, 0.0002),
    cd: channel(0.021, 0.00002),
    cm: channel(-0.071, 0.00002),
  };
}

function steadyRansEvidence(): PolarEvidencePoint {
  return {
    a: 4,
    cl: 0.62,
    cd: 0.021,
    cm: -0.071,
    status: "done",
    source: "solved",
    regime: "rans",
    fidelity: "rans",
    converged: true,
    stalled: false,
    unsteady: false,
    ransHoldCertificate: holdCertificate(),
  };
}

function forceArtifacts(paths: string[], camel = false): Record<string, unknown> {
  return {
    [camel ? "evidenceArtifacts" : "evidence_artifacts"]: paths.map(
      (path) => ({ kind: "force_coefficients", path }),
    ),
  };
}

describe("current RANS final-window proof", () => {
  it("accepts an exact all-channel current hold certificate", () => {
    const classified = classifyPolarEvidence([steadyRansEvidence()]);

    expect(classified.classifications[0]).toMatchObject({
      state: "accepted",
      reasons: [],
    });
  });

  it("keeps an absent proof compatible for legacy RANS evidence", () => {
    const { ransHoldCertificate: _proof, ...legacy } = steadyRansEvidence();
    const classified = classifyPolarEvidence([legacy]);

    expect(classified.classifications[0]).toMatchObject({
      state: "accepted",
      reasons: [],
    });
  });

  it("routes a current explicit missing proof to targeted FAST URANS", () => {
    const classified = classifyPolarEvidence([
      { ...steadyRansEvidence(), ransHoldCertificate: null },
    ]);

    expect(classified.needsUransAoas).toEqual([4]);
    expect(classified.hardRejectedAoas).toEqual([]);
    expect(classified.classifications[0]).toMatchObject({
      state: "needs_urans",
      reasons: ["missing-rans-hold-certificate"],
    });
  });

  it("routes malformed current proof to targeted FAST URANS without broad promotion", () => {
    const certificate = holdCertificate();
    const classified = classifyPolarEvidence([
      {
        ...steadyRansEvidence(),
        ransHoldCertificate: { ...certificate, cm: { ...certificate.cm, relative_spread: 0.5 } },
      },
    ]);

    expect(classified.needsUransAoas).toEqual([4]);
    expect(classified.hardRejectedAoas).toEqual([]);
    expect(classified.classifications[0]).toMatchObject({
      state: "needs_urans",
      reasons: ["invalid-rans-hold-certificate"],
    });
  });

  it("MUST-CATCH: refuses a structurally valid proof whose means do not bind the projected coefficients", () => {
    const classified = classifyPolarEvidence([
      { ...steadyRansEvidence(), cl: 0.621 },
    ]);

    expect(classified.needsUransAoas).toEqual([4]);
    expect(classified.hardRejectedAoas).toEqual([]);
    expect(classified.classifications[0]).toMatchObject({
      state: "needs_urans",
      reasons: ["rans-hold-coefficient-mismatch"],
    });
  });

  it("does not disguise a genuine RANS non-convergence as a proof-only handoff", () => {
    const classified = classifyPolarEvidence([
      {
        ...steadyRansEvidence(),
        converged: false,
        ransHoldCertificate: null,
      },
    ]);

    expect(classified.classifications[0].state).toBe("rejected");
    expect(classified.classifications[0].reasons).toEqual(
      expect.arrayContaining(["not-converged", "missing-rans-hold-certificate"]),
    );
  });

  it("detects newest classic-plus-numbered force files per nested case and dialect", () => {
    const root = "case-a/nested/evidence/openfoam/postProcessing/forceCoeffs1";
    const sibling = "case-b/nested/evidence/openfoam/postProcessing/forceCoeffs1";
    const ambiguous = (paths: string[]) =>
      hasAmbiguousRansForceGeneration(forceArtifacts(paths));
    const continuation = `${root}/1753/coefficient.dat`;
    for (const pair of [
      ["0/coefficient.dat", "0/forceCoeffs.dat"],
      ["0/coefficient_1.dat", "0/forceCoeffs_2.dat"],
      ["0/coefficient.dat", "0.0/coefficient.dat"],
      ["6e2/forceCoeffs_1.dat", "600/forceCoeffs_2.dat"],
    ]) {
      const conflict = pair.map((path) => `${root}/${path}`);
      expect(ambiguous(conflict)).toBe(true);
      expect(ambiguous([...conflict, `${sibling}/1753/coefficient.dat`])).toBe(true);
      expect(ambiguous([...conflict, continuation])).toBe(false);
      expect(ambiguous([continuation, ...conflict])).toBe(false);
    }
    expect(
      ambiguous([`${root}/0/coefficient.dat`, `${sibling}/0.0/forceCoeffs.dat`]),
    ).toBe(false);
    for (const filename of ["coefficient", "forceCoeffs"]) {
      expect(
        hasAmbiguousRansForceGeneration(
          forceArtifacts([
            `case-a/nested/evidence/openfoam/postProcessing/forceCoeffs1/0/${filename}.dat`,
            `case-a/nested/evidence/openfoam/postProcessing/forceCoeffs1/0/${filename}_0.dat`,
          ]),
        ),
      ).toBe(true);
    }
    expect(
      hasAmbiguousRansForceGeneration(
        forceArtifacts([
          "case-a/nested/postProcessing/forceCoeffs1/0/coefficient.dat",
          "case-a/nested/postProcessing/forceCoeffs1/0/coefficient_0.dat",
          "case-a/nested/postProcessing/forceCoeffs1/1753/coefficient.dat",
        ]),
      ),
    ).toBe(false);
    expect(
      hasAmbiguousRansForceGeneration(
        forceArtifacts([
          "case-a/postProcessing/forceCoeffs1/0/coefficient.dat",
          "case-b/postProcessing/forceCoeffs1/0/coefficient_0.dat",
        ]),
      ),
    ).toBe(false);
  });

  it("fails closed on duplicate numeric generations while ignoring malformed paths and metadata", () => {
    const root = "case-a/postProcessing/forceCoeffs1";
    expect(
      hasAmbiguousRansForceGeneration(
        forceArtifacts([
          `${root}/0/coefficient_1.dat`,
          `${root}/0/coefficient_1.dat`,
          `${root}/0/coefficient_10.dat`,
          `${root}/0/coefficient.dat/unrelated`,
        ]),
      ),
    ).toBe(false);
    expect(
      hasAmbiguousRansForceGeneration(
        forceArtifacts([
          `${root}/0/coefficient.dat`,
          `${root}/0/forceCoeffs.dat`,
          `${root}/1/coefficient.dat/unrelated`,
        ]),
      ),
    ).toBe(true);
    expect(
      hasAmbiguousRansForceGeneration(
        forceArtifacts([
          "case-a/postProcessing/forceCoeffs1/0/coefficient_1.dat",
          "case-a/postProcessing/forceCoeffs1/0/coefficient_01.dat",
        ]),
      ),
    ).toBe(true);
    expect(
      hasAmbiguousRansForceGeneration({
        iterations: 1382,
        rans_hold_certificate: { end_iteration: 2060 },
        evidence_artifacts: [
          {
            kind: "force_coefficients",
            path: "case-a/postProcessing/forceCoeffs1/1e999/coefficient.dat",
          },
          {
            kind: "force_coefficients",
            path: "case-a/postProcessing/forceCoeffs1/1e999/coefficient_0.dat",
          },
          {
            kind: "force_coefficients",
            path: "case-a/postProcessing/forceCoeffs1/0/coefficient_bad.dat",
          },
          {
            kind: "log",
            path: "case-a/postProcessing/forceCoeffs1/0/coefficient_0.dat",
          },
          {
            kind: "force_coefficients",
            path: "/case-a/postProcessing/forceCoeffs1/0/coefficient_0.dat",
          },
        ],
      }),
    ).toBe(false);
    expect(
      hasAmbiguousRansForceGeneration(
        forceArtifacts([
          "case-a/postProcessing/forceCoeffs1/0/coefficient.dat",
          "case-a/postProcessing/forceCoeffs1/0/coefficient_0.dat",
        ], true),
      ),
    ).toBe(true);
  });

  it("makes the path bit reject steady RANS without changing URANS", () => {
    const rans = classifyPolarEvidence([
      {
        ...steadyRansEvidence(),
        validForPolar: true,
        evidencePayload: {
          ...forceArtifacts([
            "case-a/postProcessing/forceCoeffs1/0/coefficient.dat",
            "case-a/postProcessing/forceCoeffs1/0/coefficient_0.dat",
          ]),
          first_order_fallback: true,
          iterations: 1382,
          rans_hold_certificate: { end_iteration: 2060 },
        },
      },
    ]);
    expect(rans.classifications[0]).toMatchObject({
      state: "rejected",
      reasons: [AMBIGUOUS_RANS_FORCE_GENERATION_REASON],
    });
    expect(rans.needsUransAoas).toEqual([]);
    expect(rans.hardRejectedAoas).toEqual([4]);

    const projected = classifyPolarEvidence([
      { ...steadyRansEvidence(), ambiguousRansForceGeneration: true },
    ]);
    expect(projected.classifications[0]).toMatchObject({
      state: "rejected",
      reasons: [AMBIGUOUS_RANS_FORCE_GENERATION_REASON],
    });

    const urans = classifyPolarEvidence([
      {
        ...steadyRansEvidence(),
        regime: "urans",
        fidelity: "urans_precalc",
        unsteady: true,
        stalled: true,
        hasForceHistory: true,
        hasVideo: true,
        evidencePayload: forceArtifacts([
          "case-a/postProcessing/forceCoeffs1/0/coefficient.dat",
          "case-a/postProcessing/forceCoeffs1/0/coefficient_0.dat",
        ]),
      },
    ]);
    expect(urans.classifications[0]).toMatchObject({
      state: "accepted",
      reasons: [],
    });
  });
});
