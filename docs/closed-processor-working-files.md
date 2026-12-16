# Closed processor working-file registration

The operator can record and reverify a remotely restored processor-file bundle
for one exact closed case on its configured HZ worker. This is separate from the
read-only preview. A successful preview never authorizes registration or cleanup.

Run the new CLI directly in the configured remote-solver environment:

```sh
node --import tsx apps/sweeper/src/processor-working-file-registration-cli.ts --register '<compact ProcessorProbePins JSON>'
node --import tsx apps/sweeper/src/processor-working-file-registration-cli.ts --verify-registered '<compact ProcessorProbePins JSON>'
```

Each command requires the same eleven immutable strings as preview: the seven
`source` fields (`instanceId`, `solverId`, `engineJobId`, `planSha256`,
`readbackSha256`, `scientificSha256`, `casePath`) and `scopeSha256`,
`receiptSha256`, `generation`, `proofGeneration`. Supply one compact JSON object;
duplicate keys, whitespace variants, extra fields, batch selectors and omitted
pins are refused. Registration consistently normalizes field order before every
probe, including replay, so JSONB key ordering cannot change `requestSha256`.

Both modes run `probeProcessorWorkingFiles` themselves. They require a new
force-fetched, exact-generation remote transfer, authentication of the complete
scope/receipt/manifest/archive bundle and every bundled member, and full ordinary
closed-job native validation both before and after that transfer. No earlier
preview or caller-supplied result can substitute for those checks. Production uses
the installed native peer and `RetentionFiles` service backend.

Registration adds only this value at
`sim_jobs.strip_report.closedProcessorFileRead[casePath]`:

```ts
{ version: 1, pins: ProcessorProbePins, authoritySha256: string, proof: ProcessorProbeResult }
```

The authority digest is calculated in PostgreSQL from the immutable job, request,
registered worker/upstream and promise identities and the original ordinary and
scientific receipts. A separate transient digest pins current settings, acknowledged
stops and all ordinary/scientific readback dependencies across each invocation and
the write. Raw configuration, credentials and evidence payloads do not leave the
database in this snapshot. No new timestamp or invented provenance is added to the
receipt. The stored probe proof retains
`authorizesRegistration: false` and `authorizesCleanup: false`.

The full probe runs on a strictly read-only database connection. Only after its
native and network work finishes does registration open a short database
transaction to lock the job/settings/promise, recheck closure and authority, and
compare-and-swap the new case entry. That transaction contains no native or
network I/O. It preserves all other strip-report keys and every sibling case.
An identical registration is freshly probed but causes no database update.
Malformed metadata, unknown versions, another owner, or a different immutable
value for the same case are refused rather than replaced or repaired.

`--verify-registered` opens only a read-only pool. It reads and validates the
stored identity before contacting the remote source, repeats the full live probe,
and checks exact JSONB equality against both the original entry and the fresh
proof afterward. Missing registration is refused before a remote transfer.

Only success prints one JSON object with `version: 1`, `registered: true`,
`verified: true`, `casePath`, `scopeSha256`, `receiptSha256`, and
`authorizesCleanup: false`. Failure prints a fixed diagnostic to stderr, emits no
success object and exits unsuccessfully. Cancellation awaits the probe's native
child and database work; configuration and provider exception details are never
printed.

Registration records a verified read of immutable remote custody. It confers no
cleanup authority, removes no native files, changes no original storage, and
does not change job execution state, promises, solver evidence or CFD eligibility. These
boundaries retain the registered-worker, immutable-generation and server-side
credential assumptions in [security-assumptions.md](../security-assumptions.md).
