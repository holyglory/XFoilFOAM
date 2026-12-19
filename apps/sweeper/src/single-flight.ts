export type BackgroundTask = () => Promise<unknown>;

export type SingleFlightBackgroundRunner = {
  (task: BackgroundTask): boolean;
  join(): Promise<void>;
};

/**
 * Return a non-blocking runner that admits at most one background task at a
 * time. A rejected task is reported and releases the slot for a later pass.
 */
export function createSingleFlightBackgroundRunner(
  onError: (error: unknown) => void,
): SingleFlightBackgroundRunner {
  let running: Promise<void> | null = null;
  const schedule = ((task: BackgroundTask) => {
    if (running) return false;
    running = Promise.resolve()
      .then(task)
      .then(() => undefined)
      .catch(onError)
      .finally(() => {
        running = null;
      });
    return true;
  }) as SingleFlightBackgroundRunner;
  schedule.join = async () => {
    const active = running;
    if (active) await active;
  };
  return schedule;
}
