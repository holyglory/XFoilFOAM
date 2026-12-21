import { describe, expect, it } from "vitest";
import { progressiveMaterialDomainRecipe, progressiveUnsteadyRecipe } from "../src/progressive-cfd-numerical-recovery";

describe("bounded rhoPimpleFoam numerical recovery", () => {
  it("keeps a compact FAST failure single-use without changing V1 recovery history", () => {
    const tail = {recipe_id:"openfoam-fast-rho-tail-v2", selection:{solver:"rhoSimpleFoam",pressureKind:"absolute"},
      solver:{nIterations:2300,momentumScheme:"linearUpwind"}};
    expect(progressiveMaterialDomainRecipe(tail,2)).toBeNull();
    for (const reason of ["hard_solver","needs_urans"] as const)
      expect(progressiveUnsteadyRecipe(tail,reason)).toBeNull();
    const original = {...tail,recipe_id:"openfoam-fast-rho-tail-v1"};
    for (const recipe of [progressiveMaterialDomainRecipe(original,2),
      progressiveUnsteadyRecipe(original,"hard_solver"),progressiveUnsteadyRecipe(original,"needs_urans")])
      expect(recipe).toMatchObject({recipe_id:original.recipe_id,selection:{solver:"rhoPimpleFoam"}});
  });

  it("uses one conservative hard-solver retry and does not repeat it", () => {
    const recovery = progressiveUnsteadyRecipe(
      {
        selection: { solver: "rhoPimpleFoam", pressureKind: "absolute" },
        solver: { momentumScheme: "linearUpwind", transientMaxCourant: 4 },
      },
      "hard_solver",
    );

    expect(recovery).toMatchObject({
      selection: {
        solver: "rhoPimpleFoam",
        reason: "bounded_hard_solver_recovery",
      },
      solver: { momentumScheme: "upwind", transientMaxCourant: 0.2 },
    });
    expect(progressiveUnsteadyRecipe(recovery!, "hard_solver")).toBeNull();
  });
});
