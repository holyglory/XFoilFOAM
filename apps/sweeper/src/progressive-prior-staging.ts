export interface PriorPromiseStagingIdentity {
  promiseId: string;
  executionId: string;
  sequence: number;
}

export interface PriorPromiseStagingHint extends PriorPromiseStagingIdentity {
  solverId: string;
  upstreamBaseUrl: string;
  assignmentSignature: string;
  expiresAt: number;
}

// Created by index.ts and passed explicitly across its independent DB pools.
// This is a scheduling hint only; the staging transaction remains authoritative.
export class ProgressivePriorStagingPriority {
  private readonly pending = new Map<
    string,
    { hint: PriorPromiseStagingHint; afterProgress: () => void }
  >();
  private backlogTurns = 0;

  private prune(now: number) {
    for (const [id, entry] of this.pending)
      if (entry.hint.expiresAt <= now) this.pending.delete(id);
  }

  request(
    identity: Omit<PriorPromiseStagingHint, "expiresAt">,
    afterProgress: () => void,
    now = Date.now(),
  ) {
    this.prune(now);
    if (!this.pending.has(identity.promiseId) && this.pending.size >= 64)
      return;
    this.pending.set(identity.promiseId, {
      hint: { ...identity, expiresAt: now + 120_000 },
      afterProgress,
    });
  }

  next(preferActive: boolean, now = Date.now()) {
    this.prune(now);
    // Fresh turns are unchanged. Even backlog turns give this queue at most
    // one in four selections, shared across all lanes of this service instance.
    if (preferActive) return undefined;
    this.backlogTurns = (this.backlogTurns + 1) % 4;
    if (this.backlogTurns !== 0) return undefined;
    const entry = this.pending.entries().next().value;
    if (!entry) return undefined;
    const [id, pending] = entry;
    this.pending.delete(id);
    this.pending.set(id, pending);
    return pending.hint;
  }

  progressed(executionId: string, now = Date.now()) {
    this.prune(now);
    for (const entry of this.pending.values())
      if (entry.hint.executionId === executionId) entry.afterProgress();
  }

  clear(promiseId: string) {
    this.pending.delete(promiseId);
  }
}
