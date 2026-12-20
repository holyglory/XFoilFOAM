# Owner-driven HUB live report assist

The isolated HUB progress worker keeps one persistent child for live reports.
Only existing automatic settlement owners activate it. It has no notification
listener, terminal selector, settlement call, admission or independent poller.
Manual, non-HUB and in-process progress paths retain their existing behavior.

The parent captures and reserves up to 512 current active dispatch IDs before
settlement starts. Jobs need no pending report at capture: a report uploaded
during settlement remains eligible. Exact stopped executions, inactive jobs and
current main flights are excluded. The child rechecks active-only readiness with
the existing selector and exact report apply path on every round. The parent
does not process reserved jobs until the child drains. Only typed owner/execution
IDs cross IPC; no report, history, database row or credential is sent.

The child retains the 15-second initial delay, six executions per round, sixteen
reports per execution, 96-job fairness memory, and existing productive/idle/error gaps. Its
roster stays fixed while owners share a flight. New admissions wait for the next
opportunity. If the complete active roster exceeds 512, the child is reaped and
the original inline lane handles the untruncated scope instead.

Three parent query connections, one assist query connection and postgres-js's
separate listener preserve the previous five-connection service budget. Both
processes install the existing report and attempt archive readers. A release
joins current work; repeated release/abort joins the same drain. The last owner
ends the assist flight before the child acknowledges a subsequent start.
IPC failure or a 30-second control/drain deadline stops
the child, with a five-second forced-exit bound. Inline fallback starts only
after process close and releases every reservation. Parent loss independently
terminates the child even during synchronous CPU work: the existing Linux
parent-death fence is installed before exec by a small standard-library Python
shim. The Node runtime image already ships `/usr/bin/python3`. An unavailable
fence fails closed to the reaped-child inline fallback, without a new dependency
or runtime configuration. Ordinary signal-driven drains retain the five-second
forced-exit bound.

This isolates synchronous terminal CPU work, including JSON/history validation.
It does not release a campaign row lock held by settlement: same-campaign live
projection still obeys that lock. Lock scope, proof authority, numerical policy,
leases, evidence and terminal settlement are unchanged.
