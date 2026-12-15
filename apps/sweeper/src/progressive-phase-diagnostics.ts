import { monitorEventLoopDelay, performance } from "node:perf_hooks";

type Phase =
  | "local_admission" | "local_claim" | "local_compose"
  | "remote_admission" | "remote_claim" | "remote_compose" | "remote_bind"
  | "hub_progress_batch" | "report_reconciliation";

const SAMPLE_MS = 100;
const SLOW_MS = 2_000;
const REPORT_MS = 30_000;
const runtime = {
  now: () => performance.now(),
  utilization: (previous?: ReturnType<typeof performance.eventLoopUtilization>) =>
    performance.eventLoopUtilization(previous),
  delay: monitorEventLoopDelay,
};
const rounded = (value: number) => Math.round(value * 100) / 100;
function bestEffort<T>(action: () => T): T | undefined {
  try { return action(); } catch { return undefined; }
}

// One histogram/timer for all overlapping phases, never one sampler per job.
// The factory also lets the existing service tests control time without waits.
export function createSweeperPhaseDiagnostics(clock = runtime) {
  type Span = {
    phase: Phase;
    started: number;
    startedAt: string;
    cpu: NodeJS.CpuUsage;
    utilization: ReturnType<typeof performance.eventLoopUtilization>;
    delayMaxMs: number | null;
    samplerDelayMaxMs: number;
  };
  type Snapshot = ReturnType<typeof snapshot>;
  type Bucket = {
    active: Set<Span>;
    completed: number;
    failed: number;
    slow: number;
    elapsedMaxMs: number;
    sample: Snapshot | null;
    lastReport: number;
    since: string;
  };
  const buckets = new Map<Phase, Bucket>();
  const active = new Set<Span>();
  let histogram: ReturnType<typeof monitorEventLoopDelay> | undefined;
  let sampler: ReturnType<typeof setInterval> | undefined;
  let pending: ReturnType<typeof setTimeout> | undefined;
  let lastSample = 0;

  function sample(span: Span, now: number) {
    if (histogram && histogram.count > 0) {
      span.delayMaxMs = Math.max(span.delayMaxMs ?? 0, histogram.max / 1e6);
    }
    // Also retain overdue timer time if synchronous work finishes before the
    // histogram gets its next turn. This is separate from histogram samples.
    span.samplerDelayMaxMs = Math.max(span.samplerDelayMaxMs,
      now - Math.max(lastSample, span.started) - SAMPLE_MS, 0);
  }

  function snapshot(span: Span, now: number) {
    sample(span, now);
    const cpu = process.cpuUsage(span.cpu);
    const utilization = clock.utilization(span.utilization);
    const memory = process.memoryUsage();
    return {
      startedAt: span.startedAt,
      observedAt: new Date().toISOString(),
      elapsedMs: rounded(now - span.started),
      eventLoopDelayMaxMs: span.delayMaxMs === null ? null : rounded(span.delayMaxMs),
      samplerDelayMaxMs: rounded(span.samplerDelayMaxMs),
      eventLoopUtilization: Math.round(utilization.utilization * 10_000) / 10_000,
      eventLoopActiveMs: rounded(utilization.active),
      eventLoopIdleMs: rounded(utilization.idle),
      processCpuUserMs: rounded(cpu.user / 1000),
      processCpuSystemMs: rounded(cpu.system / 1000),
      rssBytes: memory.rss,
      heapUsedBytes: memory.heapUsed,
      externalBytes: memory.external,
    };
  }

  function report(phase: Phase, bucket: Bucket, now: number) {
    let oldest: Span | undefined;
    for (const span of bucket.active)
      if (!oldest || span.started < oldest.started) oldest = span;
    const oldestMs = oldest ? now - oldest.started : 0;
    if ((!bucket.slow && oldestMs < SLOW_MS) || now - bucket.lastReport < REPORT_MS)
      return;
    // Rate-limit attempts as well as successful writes if a metric getter fails.
    bucket.lastReport = now;
    const current = oldest && oldestMs >= SLOW_MS ? snapshot(oldest, now) : null;
    const selected = current && current.elapsedMs > (bucket.sample?.elapsedMs ?? 0)
      ? current : bucket.sample;
    const event = {
      component: "sweeper-slow-phase",
      phase,
      sampleIntervalMs: SAMPLE_MS,
      timestamp: new Date().toISOString(),
      since: bucket.since,
      active: bucket.active.size,
      completed: bucket.completed,
      failed: bucket.failed,
      slowCompleted: bucket.slow,
      elapsedMaxMs: rounded(Math.max(bucket.elapsedMaxMs, oldestMs)),
      oldestActiveMs: rounded(oldestMs),
      // CPU/ELU are process context over this sample, not exclusive phase CPU;
      // overlapping samples must not be added together.
      sample: selected,
    };
    bucket.completed = bucket.failed = bucket.slow = bucket.elapsedMaxMs = 0;
    bucket.sample = null;
    bucket.since = event.timestamp;
    bestEffort(() => console.warn(JSON.stringify(event)));
  }

  function flush() {
    if (pending) clearTimeout(pending);
    pending = undefined;
    const now = clock.now();
    let next = Infinity;
    for (const [phase, bucket] of buckets) {
      bestEffort(() => report(phase, bucket, now));
      if (bucket.slow) next = Math.min(next, Math.max(1, REPORT_MS - (now - bucket.lastReport)));
    }
    // Preserve suppressed completions, including failures, in one bounded
    // trailing report. No sampling or referenced handle remains while idle.
    if (Number.isFinite(next)) {
      pending = setTimeout(() => bestEffort(flush), next);
      pending.unref();
    }
  }

  function stopSampler() {
    if (sampler) bestEffort(() => clearInterval(sampler));
    sampler = undefined;
    if (histogram) bestEffort(() => histogram!.disable());
    histogram = undefined;
  }

  function begin(phase: Phase) {
    const span: Span = {
      phase, started: clock.now(), startedAt: new Date().toISOString(),
      cpu: process.cpuUsage(), utilization: clock.utilization(),
      delayMaxMs: null, samplerDelayMaxMs: 0,
    };
    if (!active.size) {
      try {
        histogram = clock.delay({ resolution: SAMPLE_MS });
        histogram.enable();
        lastSample = span.started;
        sampler = setInterval(() => bestEffort(() => {
          const now = clock.now();
          for (const entry of active) bestEffort(() => sample(entry, now));
          histogram?.reset();
          lastSample = now;
          for (const [name, bucket] of buckets) bestEffort(() => report(name, bucket, now));
        }), SAMPLE_MS);
        sampler.unref();
      } catch {
        stopSampler();
        return;
      }
    }
    if (!buckets.has(phase)) buckets.set(phase, {
      active: new Set(), completed: 0, failed: 0, slow: 0, elapsedMaxMs: 0,
      sample: null, lastReport: -Infinity, since: span.startedAt,
    });
    buckets.get(phase)!.active.add(span);
    active.add(span);
    return span;
  }

  function finish(span: Span, failed: boolean) {
    const bucket = buckets.get(span.phase)!;
    try {
      const now = clock.now();
      const elapsed = now - span.started;
      bucket.completed++;
      if (failed) bucket.failed++;
      bucket.elapsedMaxMs = Math.max(bucket.elapsedMaxMs, elapsed);
      if (elapsed >= SLOW_MS) {
        bucket.slow++;
        const current = snapshot(span, now);
        if (current.elapsedMs >= (bucket.sample?.elapsedMs ?? 0)) bucket.sample = current;
      }
    } finally {
      bucket.active.delete(span);
      active.delete(span);
      if (!active.size) stopSampler();
      bestEffort(flush);
    }
  }

  return async function observe<T>(phase: Phase, work: () => Promise<T>): Promise<T> {
    const span = bestEffort(() => begin(phase));
    let failed = true;
    try {
      const result = await work();
      failed = false;
      return result;
    } finally {
      if (span) bestEffort(() => finish(span, failed));
    }
  };
}

export const observeSweeperPhase = createSweeperPhaseDiagnostics();
