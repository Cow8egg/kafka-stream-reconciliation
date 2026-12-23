WITH distinct_events AS (
  SELECT DISTINCT bucket, event_id, revision, event_minute, cents, order_id, kind
  FROM source_data WHERE schema_id = 1
), classified AS (
  SELECT *, COUNT(*) OVER (PARTITION BY bucket, event_id, revision) AS variants
  FROM distinct_events
), ranked AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY bucket, event_id ORDER BY revision DESC) AS priority
  FROM classified WHERE variants = 1
), accepted AS (
  SELECT bucket, SUM(CASE WHEN priority=1 THEN cents ELSE 0 END) AS total,
         LISTAGG(event_id || '.' || revision || '@' || event_minute || '=' || cents || '/' || order_id || '/' || kind, '|')
           WITHIN GROUP (ORDER BY event_id || '.' || revision) AS history
  FROM ranked GROUP BY bucket
), quarantined AS (
  SELECT bucket, LISTAGG(DISTINCT event_id || '.' || revision, '|')
           WITHIN GROUP (ORDER BY event_id || '.' || revision) AS conflicts
  FROM classified WHERE variants > 1 GROUP BY bucket
)
SELECT b.bucket, COALESCE(a.total,0), COALESCE(a.history,''), COALESCE(q.conflicts,'')
FROM (SELECT DISTINCT bucket FROM source_data) b
LEFT JOIN accepted a ON b.bucket=a.bucket
LEFT JOIN quarantined q ON b.bucket=q.bucket
ORDER BY b.bucket
