-- active_decisions.sql
-- Active architecture decisions, most recently decided first.

SELECT d.id,
       d.title,
       d.summary,
       datetime(d.decided_at, 'unixepoch') AS decided_at,
       datetime(d.valid_from, 'unixepoch') AS valid_from,
       datetime(d.valid_until, 'unixepoch') AS valid_until,
       d.decision_text,
       d.rationale,
       d.consequences
  FROM decisions d
 WHERE d.status = 'active'
   AND (d.valid_until IS NULL OR d.valid_until > unixepoch())
   AND NOT EXISTS (SELECT 1 FROM relations r
                    WHERE r.target_object_id = d.object_id AND r.status = 'active'
                      AND r.relation IN ('supersedes', 'invalidates'))
 ORDER BY d.decided_at DESC, d.id DESC;
