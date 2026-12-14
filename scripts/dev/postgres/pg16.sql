-- Shared baseline; template initialization runs as an unprivileged seed role.
-- Fail unsupported servers without creating schema or depending on a DB name.
SELECT 1 / (current_setting('server_version_num')::integer >= 160000)::integer
    AS pg16_or_newer;
