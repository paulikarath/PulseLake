-- Insert facts for the staged hour. ON CONFLICT makes re-runs a no-op.
INSERT INTO warehouse.fact_events
    (event_id, date_key, actor_key, repo_key, event_type_key,
     created_at, event_hour, commit_count, action)
SELECT s.event_id,
       TO_CHAR(s.event_date, 'YYYYMMDD')::INT,
       a.actor_key,
       r.repo_key,
       t.event_type_key,
       s.created_at,
       s.event_hour,
       s.commit_count,
       s.action
FROM staging.events_hour s
JOIN warehouse.dim_actor a      ON a.actor_id = s.actor_id
JOIN warehouse.dim_repo r       ON r.repo_id = s.repo_id
JOIN warehouse.dim_event_type t ON t.event_type = s.event_type
ON CONFLICT (event_id, date_key) DO NOTHING;
