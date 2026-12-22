import { isEngineIdentity } from "../../engine-client/src/engine-identity";
import { FAST_WAKE_POOL, isFastWakeEngine } from "../../engine-client/src/fast-wake";
import type { EngineIdentity } from "../../engine-client/src/types";

export interface ProgressiveRemoteCapabilities {
  /** Installed gateway support is only a reason to request a live probe. */
  fastFiniteDGatewayVersion?: 1;
  fastFiniteDVersion?: 1;
  fastFiniteDEngineBuild?: string;
  fastRhoTailGatewayVersion?: 1;
  fastRhoTailVersion?: 1;
  fastRhoTailV2GatewayVersion?: 2;
  fastRhoTailV2Version?: 2;
  /** Ordinary compact protocol support on this controller. A live pool
   * observation is separately required to consume or start an assignment. */
  fastRhoRolloutVersion?: 1;
  fastRhoRolloutEngineBuild?: string;
  fastGasSelectorGatewayVersion?: 1;
  fastGasSelectorVersion?: 1;
  fastGasSelectorV2GatewayVersion?: 2;
  fastGasSelectorV2Version?: 2;
  /** All serving workers confirmed the pre-solve gas projection check. */
  fastGasProjectionVersion?: 1;
  fastWakeGatewayVersion?: 1;
  fastWakeVersion?: 1;
  checkpointArchiveVersion?: 1;
  localTimeStepVersion?: number | null;
  version: 1;
  solverBudgetVersion: 2;
  meshRecoveryVersion: number;
  uransRecoveryVersion: number | null;
  engine: EngineIdentity;
  executionPools: string[];
}

export function parseProgressiveRemoteCapabilities(
  value: unknown,
): ProgressiveRemoteCapabilities | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const raw = value as Record<string, unknown>;
  if (
    raw.version !== 1 ||
    raw.solverBudgetVersion !== 2 ||
    (raw.localTimeStepVersion != null &&
      (!Number.isSafeInteger(raw.localTimeStepVersion) ||
        Number(raw.localTimeStepVersion) < 0)) ||
    !Number.isSafeInteger(raw.meshRecoveryVersion) ||
    Number(raw.meshRecoveryVersion) < 0 ||
    !(
      raw.uransRecoveryVersion === null ||
      (Number.isSafeInteger(raw.uransRecoveryVersion) &&
        Number(raw.uransRecoveryVersion) >= 0)
    ) ||
    !isEngineIdentity(raw.engine) ||
    !Array.isArray(raw.executionPools) ||
    raw.executionPools.length < 1 ||
    raw.executionPools.length > 16 ||
    raw.executionPools.some(
      (pool) => typeof pool !== "string" || !pool.trim() || pool.length > 128,
    ) ||
    new Set(raw.executionPools).size !== raw.executionPools.length
  )
    return null;
  return {
    version: 1,
    solverBudgetVersion: 2,
    ...(raw.fastFiniteDGatewayVersion===1 && raw.meshRecoveryVersion===3 &&
        isFastWakeEngine(raw.engine) && raw.executionPools.includes(FAST_WAKE_POOL) &&
        typeof raw.fastFiniteDEngineBuild==="string" && /^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$/.test(raw.fastFiniteDEngineBuild)
      ? {fastFiniteDGatewayVersion:1 as const,fastFiniteDEngineBuild:raw.fastFiniteDEngineBuild,
          ...(raw.fastFiniteDVersion===1 ? {fastFiniteDVersion:1 as const} : {})} : {}),
    ...(raw.fastRhoTailGatewayVersion === 1 && raw.meshRecoveryVersion === 3 &&
        isFastWakeEngine(raw.engine) && raw.executionPools.includes(FAST_WAKE_POOL)
      ? {
          fastRhoTailGatewayVersion: 1 as const,
          ...(raw.fastRhoTailV2GatewayVersion === 2 ? {
            fastRhoTailV2GatewayVersion: 2 as const,
            ...(raw.fastRhoRolloutVersion===1 && typeof raw.fastRhoRolloutEngineBuild==="string" &&
                /^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$/.test(raw.fastRhoRolloutEngineBuild)
              ? {fastRhoRolloutVersion:1 as const,fastRhoRolloutEngineBuild:raw.fastRhoRolloutEngineBuild} : {}),
            ...(raw.fastRhoTailV2Version === 2 && raw.fastGasProjectionVersion === 1
              ? { fastRhoTailV2Version: 2 as const, fastGasProjectionVersion: 1 as const } : {}),
          } : {}),
          ...(raw.fastRhoTailVersion === 1 && raw.fastGasProjectionVersion === 1
            ? { fastRhoTailVersion: 1 as const, fastGasProjectionVersion: 1 as const } : {}),
        } : {}),
    ...(raw.fastGasSelectorGatewayVersion === 1 && raw.meshRecoveryVersion === 3 &&
        isFastWakeEngine(raw.engine) && raw.executionPools.includes(FAST_WAKE_POOL)
      ? {
          fastGasSelectorGatewayVersion: 1 as const,
          ...(raw.fastGasSelectorV2GatewayVersion === 2 ? {
            fastGasSelectorV2GatewayVersion: 2 as const,
            ...(raw.fastGasSelectorV2Version === 2 && raw.fastGasProjectionVersion === 1
              ? { fastGasSelectorV2Version: 2 as const, fastGasProjectionVersion: 1 as const } : {}),
          } : {}),
          ...(raw.fastGasSelectorVersion === 1 && raw.fastGasProjectionVersion === 1
            ? { fastGasSelectorVersion: 1 as const, fastGasProjectionVersion: 1 as const } : {}),
        } : {}),
    ...(raw.fastWakeGatewayVersion === 1 && raw.meshRecoveryVersion === 3 &&
        isFastWakeEngine(raw.engine) && raw.executionPools.includes(FAST_WAKE_POOL)
      ? {
          fastWakeGatewayVersion: 1 as const,
          // A gateway-only controller sent fastWakeVersion alone. Never
          // interpret that older heartbeat as an all-workers observation.
          ...(raw.fastWakeVersion === 1 ? { fastWakeVersion: 1 as const } : {}),
        } : {}),
    ...(raw.checkpointArchiveVersion === 1 ? { checkpointArchiveVersion: 1 as const } : {}),
    ...(raw.localTimeStepVersion != null
      ? { localTimeStepVersion: Number(raw.localTimeStepVersion) }
      : {}),
    meshRecoveryVersion: Number(raw.meshRecoveryVersion),
    uransRecoveryVersion: raw.uransRecoveryVersion as number | null,
    engine: { ...raw.engine },
    executionPools: [...raw.executionPools] as string[],
  };
}

export function observedProgressiveRemoteCapabilities(
  metadata: unknown,
  checkedAt: Date,
) {
  if (
    typeof metadata !== "object" ||
    metadata === null ||
    !("progressiveExecutionObservedAt" in metadata) ||
    typeof metadata.progressiveExecutionObservedAt !== "string" ||
    !("progressiveExecution" in metadata)
  )
    return null;
  const age =
    checkedAt.getTime() - Date.parse(metadata.progressiveExecutionObservedAt);
  if (!Number.isFinite(age) || age < -30_000 || age >= 60_000) return null;
  return parseProgressiveRemoteCapabilities(metadata.progressiveExecution);
}
