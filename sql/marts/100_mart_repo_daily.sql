-- ELT: rebuild one day of mart_repo_daily inside PostgreSQL.
-- Parameter: %(date_key)s (e.g. 20250115), bound by pulselake.load.warehouse
DELETE FROM warehouse.mart_repo_daily WHERE date_key = %(date_key)s;

INSERT INTO warehouse.mart_repo_daily
SELECT f.date_key,
       f.repo_key,
       r.repo_name,
       COUNT(*) FILTER (WHERE t.event_type = 'WatchEvent')                          AS stars,
       COUNT(*) FILTER (WHERE t.event_type = 'ForkEvent')                           AS forks,
       COUNT(*) FILTER (WHERE t.event_type = 'PushEvent')                           AS pushes,
       COALESCE(SUM(f.commit_count) FILTER (WHERE t.event_type = 'PushEvent'), 0)   AS commits,
       COUNT(*) FILTER (WHERE t.event_type = 'IssuesEvent' AND f.action = 'opened') AS issues_opened,
       COUNT(*) FILTER (WHERE t.event_type = 'PullRequestEvent' AND f.action = 'opened') AS prs_opened,
       COUNT(DISTINCT f.actor_key) FILTER (WHERE t.category = 'code')               AS distinct_contributors
FROM warehouse.fact_events f
JOIN warehouse.dim_repo r       USING (repo_key)
JOIN warehouse.dim_event_type t USING (event_type_key)
WHERE f.date_key = %(date_key)s
GROUP BY f.date_key, f.repo_key, r.repo_name;
