-- Retained reports exceed the inline datum threshold; canonical key order and
-- complete text round trips must preserve their payload without storing rows.
WITH payload AS MATERIALIZED (
    SELECT repeat('retained-report-', 1024) AS history
), report AS (
    SELECT history, jsonb_build_object('history', history, 'version', 1) AS value
    FROM payload
)
SELECT 1 / (
    pg_column_size(value) > 8192
    AND value = jsonb_build_object('version', 1, 'history', history)
    AND (value::text::jsonb ->> 'history') = history
)::integer AS large_report_canonicalization
FROM report;
