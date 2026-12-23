WITH distinct_events AS (
  SELECT DISTINCT bucket, event_id, revision, event_minute, cents, order_id, kind
  FROM source_data WHERE schema_id = 1
), classified AS (
  SELECT *, COUNT(*) OVER (PARTITION BY bucket, event_id, revision) AS variants,
         ROW_NUMBER() OVER (PARTITION BY bucket, event_id, revision ORDER BY cents) AS variant
  FROM distinct_events
), ranked AS (
  SELECT *, variants > 1 AS disputed,
         ROW_NUMBER() OVER (PARTITION BY bucket, event_id, variants > 1 ORDER BY revision DESC) AS priority
  FROM classified WHERE variant = 1
), versions AS (
  SELECT bucket, disputed, event_id || '.' || revision AS version,
         CASE WHEN NOT disputed AND priority = 1 THEN cents ELSE 0 END AS counted,
         CASE WHEN disputed THEN event_id || '.' || revision
              ELSE event_id || '.' || revision || '@' || event_minute || '=' || cents || '/' || order_id || '/' || kind
         END AS entry
  FROM ranked
  UNION ALL
  -- A window that holds only unsupported postings still reports zero.
  SELECT DISTINCT bucket, FALSE, NULL, 0, NULL FROM source_data
)
-- One row per version. A single aggregated history string would cap the size of a window.
SELECT bucket, SUM(counted) OVER (PARTITION BY bucket), disputed, entry
FROM versions ORDER BY bucket, version
