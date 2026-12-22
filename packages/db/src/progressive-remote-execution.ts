import {
  validateProgressiveExecutionScope,
  type ProgressiveExecutionScope,
} from "../../engine-client/src/progressive-execution";
import { isFastFiniteDRequest, usesFastFiniteD, isFastRhoTailRequestV1, isFastRhoTailRequestV2, usesFastRhoTail, isFastGasSelectorRequestV1, isFastGasSelectorRequestV2, usesFastGasSelector } from "../../engine-client/src/fast-rho-tail";
import type { PolarRequest } from "../../engine-client/src/types";
import { analysisContentHash, canonicalAnalysisJson } from "./analysis-target";

/** A scheduling receipt, outside the physical/numerical request. Only the
 * ordinary, single-unit compact path can carry it. Existing envelopes retain
 * their original bytes, signatures and closed set of keys. */
export interface FastRhoRolloutBinding {
  version: 1;
  reviewSha256: string;
  receiptSha256: string;
  engineBuild: string;
  applicationSha256: string;
}

function rolloutBinding(value: FastRhoRolloutBinding, request: PolarRequest) {
  if (!value || Object.keys(value).sort().join()!=="applicationSha256,engineBuild,receiptSha256,reviewSha256,version" ||
      value.version!==1 || ![value.reviewSha256,value.receiptSha256,value.applicationSha256].every(
        digest=>typeof digest==="string" && /^[0-9a-f]{64}$/.test(digest)) ||
      typeof value.engineBuild!=="string" || !/^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$/.test(value.engineBuild) ||
      !isFastRhoTailRequestV2(request))
    throw new Error("Invalid ordinary compact FAST receipt");
  return {...value};
}

export type FastFiniteDRuntime = Pick<FastRhoRolloutBinding, "engineBuild" | "applicationSha256">;

export interface ProgressiveRemoteExecutionEnvelope {
  version: 1;
  solverId: string;
  promiseId: string;
  scope: ProgressiveExecutionScope;
  request: PolarRequest;
  fastFiniteD?: FastFiniteDRuntime;
  fastRhoRollout?: FastRhoRolloutBinding;
  contentSignature: string;
}

function requireUuid(value: unknown): asserts value is string {
  if (
    typeof value !== "string" ||
    !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(
      value,
    )
  )
    throw new Error(
      "Remote execution requires an exact solver and promise identity",
    );
}

export function sealProgressiveRemoteExecution(input: {
  solverId: string;
  promiseId: string;
  scope: unknown;
  request: PolarRequest;
  fastFiniteD?: FastFiniteDRuntime;
  fastRhoRollout?: FastRhoRolloutBinding;
}): ProgressiveRemoteExecutionEnvelope {
  requireUuid(input.solverId);
  requireUuid(input.promiseId);
  const scope = validateProgressiveExecutionScope(input.request, input.scope);
  const runtime = input.fastFiniteD;
  if (usesFastFiniteD(input.request) !== (runtime!==undefined) ||
      (runtime!==undefined && (!runtime || Object.keys(runtime).sort().join()!=="applicationSha256,engineBuild" ||
        typeof runtime.applicationSha256!=="string" || !/^[0-9a-f]{64}$/.test(runtime.applicationSha256) ||
        typeof runtime.engineBuild!=="string" || !/^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$/.test(runtime.engineBuild))))
    throw new Error("Missing or incompatible FAST finite D engine identity");
  if (usesFastFiniteD(input.request) && (scope.stage!==2 || scope.units.length!==1 || scope.continuation ||
      scope.units[0].activeBudgetSeconds!==900 || scope.units[0].alpha!==0 || !isFastFiniteDRequest(input.request)))
    throw new Error("Invalid FAST finite D assignment");
  if (usesFastRhoTail(input.request) && (scope.stage!==2 || scope.units.length!==1 || scope.continuation ||
      (!isFastRhoTailRequestV1(input.request) && !isFastRhoTailRequestV2(input.request))))
    throw new Error("Invalid FAST rho tail assignment");
  if (usesFastGasSelector(input.request) && (scope.stage!==2 || scope.units.length!==1 || scope.continuation ||
      (!isFastGasSelectorRequestV1(input.request) && !isFastGasSelectorRequestV2(input.request)))) throw new Error("Invalid FAST gas selector assignment");
  const request = JSON.parse(
    canonicalAnalysisJson(input.request),
  ) as PolarRequest;
  const payload = {
    version: 1 as const,
    solverId: input.solverId,
    promiseId: input.promiseId,
    scope,
    request,
    ...(runtime ? {fastFiniteD:{...runtime}} : {}),
    ...(input.fastRhoRollout!==undefined ? {fastRhoRollout:rolloutBinding(input.fastRhoRollout,request)} : {}),
  };
  return { ...payload, contentSignature: analysisContentHash(payload) };
}

export function verifyProgressiveRemoteExecution(
  envelope: unknown,
  expected: {
    solverId: string;
    promiseId: string;
    executionId: string;
    contentSignature: string;
  },
): ProgressiveRemoteExecutionEnvelope {
  if (!envelope || typeof envelope !== "object" || Array.isArray(envelope))
    throw new Error("Remote execution envelope is missing");
  const value = envelope as Record<string, unknown>;
  const keys = [
    "version",
    "solverId",
    "promiseId",
    "scope",
    "request",
    ...(Object.hasOwn(value,"fastFiniteD") && value.fastFiniteD!==undefined ? ["fastFiniteD"] : []),
    ...(Object.hasOwn(value,"fastRhoRollout") && value.fastRhoRollout!==undefined ? ["fastRhoRollout"] : []),
    "contentSignature",
  ];
  if (
    Object.keys(value).length !== keys.length ||
    keys.some((key) => !Object.hasOwn(value, key)) ||
    value.version !== 1
  )
    throw new Error("Remote execution envelope version or shape differs");
  if (
    value.solverId !== expected.solverId ||
    value.promiseId !== expected.promiseId ||
    typeof expected.contentSignature !== "string" ||
    !/^[0-9a-f]{64}$/.test(expected.contentSignature) ||
    value.contentSignature !== expected.contentSignature
  )
    throw new Error("Remote execution does not match its stored assignment");
  if (
    !value.request ||
    typeof value.request !== "object" ||
    Array.isArray(value.request)
  )
    throw new Error("Remote execution request is missing");
  const sealed = sealProgressiveRemoteExecution({
    solverId: value.solverId as string,
    promiseId: value.promiseId as string,
    scope: value.scope,
    request: value.request as unknown as PolarRequest,
    fastFiniteD:value.fastFiniteD as FastFiniteDRuntime | undefined,
    fastRhoRollout:value.fastRhoRollout as FastRhoRolloutBinding | undefined,
  });
  if (
    sealed.scope.executionId !== expected.executionId ||
    sealed.contentSignature !== expected.contentSignature
  )
    throw new Error(
      "Remote execution content differs from its immutable assignment",
    );
  return sealed;
}
