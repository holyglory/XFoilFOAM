-- Custody and transfer claims require reentrant transaction advisory locks.
-- Nonblocking probes release automatically at this statement's transaction end.
SELECT 1 / (
    pg_try_advisory_xact_lock(hashtextextended('xfoilfoam-fixture-preflight', 0))
    AND pg_try_advisory_xact_lock(hashtextextended('xfoilfoam-fixture-preflight', 0))
)::integer AS transaction_advisory_locks;
