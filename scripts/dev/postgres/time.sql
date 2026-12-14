-- Retention cutoffs and expiring claims use exact timestamp/interval arithmetic.
-- Fixed timestamps avoid wall-clock and session-timezone dependencies.
SELECT 1 / (
    timestamp '2024-02-29 12:00:00' + interval '1 day'
        = timestamp '2024-03-01 12:00:00'
    AND timestamp '2024-03-01 12:00:00' - timestamp '2024-02-29 12:00:00'
        = interval '24 hours'
    AND extract(epoch FROM interval '2 minutes 30 seconds') = 150
)::integer AS retention_and_lease_intervals;
