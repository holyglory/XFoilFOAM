import { vi } from "vitest";
import type { EngineMaintenanceDiskResponse } from "../../engine-client/src";

export function engineStorageFixture() {
  // Match the sweeper's CPU-admission fixtures: provide consistent disk stats
  // with room for the configured slots while keeping the real storage gate.
  const maintenanceDisk = vi.fn(
    async (): Promise<EngineMaintenanceDiskResponse> => ({
      total_bytes: 8 * 1024 ** 4,
      free_bytes: 6 * 1024 ** 4,
      used_pct: 25,
    }),
  );
  return { maintenanceDisk };
}
