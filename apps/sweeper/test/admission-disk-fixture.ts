import type { EngineClient } from "@aerodb/engine-client";

// Keep admission tests independent of the test host's media volume. The
// submit path still computes real reservations and evaluates the disk policy.
export const availableDisk: EngineClient["maintenanceDisk"] = async () => ({
  total_bytes: 500 * 1024 ** 3,
  free_bytes: 400 * 1024 ** 3,
  used_pct: 20,
});
