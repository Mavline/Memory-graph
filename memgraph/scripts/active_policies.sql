-- active_policies.sql
-- All currently in-force policies (active or locked), newest first.
-- Pure SQL, no embedding.

SELECT p.id,
       p.policy_name,
       p.scope,
       p.status,
       datetime(p.effective_from, 'unixepoch') AS effective_from,
       p.source_file,
       p.policy_text
  FROM policies p
 WHERE p.status IN ('active', 'locked')
   AND NOT EXISTS (SELECT 1 FROM relations r
                    WHERE r.target_object_id = p.object_id AND r.status = 'active'
                      AND r.relation IN ('supersedes', 'invalidates'))
 ORDER BY p.effective_from DESC, p.id DESC;
