-- ELT: rebuild one day of mart_actor_daily. Parameter: %(date_key)s
DELETE FROM warehouse.mart_actor_daily WHERE date_key = %(date_key)s;

INSERT INTO warehouse.mart_actor_daily
SELECT f.date_key,
       f.actor_key,
       a.login,
       a.is_bot,
       COUNT(*)                                                         AS events,
       COUNT(DISTINCT f.repo_key)                                       AS repos_touched,
       COUNT(*) FILTER (WHERE t.event_type = 'PushEvent')               AS pushes,
       COUNT(*) FILTER (WHERE t.event_type = 'WatchEvent')              AS stars_given,
       COUNT(*) FILTER (WHERE t.event_type IN ('IssueCommentEvent',
                                               'PullRequestReviewCommentEvent',
                                               'CommitCommentEvent'))   AS comments
FROM warehouse.fact_events f
JOIN warehouse.dim_actor a      USING (actor_key)
JOIN warehouse.dim_event_type t USING (event_type_key)
WHERE f.date_key = %(date_key)s
GROUP BY f.date_key, f.actor_key, a.login, a.is_bot;
