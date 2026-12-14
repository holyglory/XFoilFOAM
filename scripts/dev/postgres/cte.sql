-- Campaign selection and science ownership traverse parent/child evidence.
WITH RECURSIVE nodes(id, parent_id) AS (
    VALUES (1, NULL::integer), (2, 1), (3, 2)
), lineage(id, depth) AS (
    SELECT id, 0 FROM nodes WHERE parent_id IS NULL
    UNION ALL
    SELECT nodes.id, lineage.depth + 1
    FROM nodes JOIN lineage ON nodes.parent_id = lineage.id
)
SELECT 1 / (array_agg(id ORDER BY depth) = ARRAY[1, 2, 3])::integer
    AS recursive_evidence_lineage
FROM lineage;
