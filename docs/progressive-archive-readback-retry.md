# Progressive archive readback retry

`progressive-archive-readback-retry-cli.ts` accepts one exact job ID, point
signature, brokered upload ID and observed attempt count. It keeps the existing
short PostgreSQL statement and lock deadlines, the outer read deadline, the
signed assignment and source checks, the archive digest checks, and the guarded
retry update. HTTP 503 retries do not require a report read. A timeout retry
requires the exact acknowledged archived worker report before it can be
rescheduled; any mismatch fails closed without mutation.

Reader selection follows the sweeper deployment contract. `remote-solver` mode
always installs `makeWorkerDeliveryArchiveReader(db)`, so a credentialless HZ
process does not require direct GCS permissions. A hub with
`AIRFOILFOAM_EVIDENCE_BUCKET` uses the direct configured archive reader. A
bucketless hub clears the reader and refuses an archived timeout retry. The CLI
arguments cannot select a bucket, credentials, alternate reader, source, or
authority.

The selection and refusal cases are covered by the registered
`closed-progressive-retention` Coordinator test alongside the existing exact
timeout retry, assignment, acknowledgement, digest, and claim-race checks.
