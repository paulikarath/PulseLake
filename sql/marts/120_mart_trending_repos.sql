-- ELT: top 100 repos for the day by star growth against their trailing 7-day average.
-- Depends on mart_repo_daily. Parameter: %(date_key)s
DELETE FROM warehouse.mart_trending_repos WHERE date_key = %(date_key)s;

WITH today AS (
    SELECT repo_key, repo_name, stars
    FROM warehouse.mart_repo_daily
    WHERE date_key = %(date_key)s AND stars > 0
),
history AS (
    SELECT m.repo_key, SUM(m.stars)::NUMERIC / 7 AS avg_stars_7d
    FROM warehouse.mart_repo_daily m
    JOIN warehouse.dim_date d ON d.date_key = m.date_key
    WHERE d.full_date >= TO_DATE(%(date_key)s::TEXT, 'YYYYMMDD') - 7
      AND d.full_date <  TO_DATE(%(date_key)s::TEXT, 'YYYYMMDD')
    GROUP BY m.repo_key
),
scored AS (
    SELECT t.repo_key, t.repo_name, t.stars,
           COALESCE(h.avg_stars_7d, 0) AS avg_stars_7d,
           ROUND(t.stars / NULLIF(COALESCE(h.avg_stars_7d, 0), 0), 2) AS growth_ratio
    FROM today t
    LEFT JOIN history h USING (repo_key)
)
INSERT INTO warehouse.mart_trending_repos
SELECT %(date_key)s,
       ROW_NUMBER() OVER (ORDER BY stars - avg_stars_7d DESC, stars DESC, repo_key),
       repo_key, repo_name, stars, avg_stars_7d, growth_ratio
FROM scored
ORDER BY stars - avg_stars_7d DESC, stars DESC, repo_key
LIMIT 100;
