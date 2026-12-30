-- DEV-10 采样完整率：运营时段 08:00–20:00 每机每 30 秒一个应采槽，实际唯一采样槽数占比（%）。
WITH RECURSIVE days(d) AS (
    SELECT DATE(@from_ts)
    UNION ALL
    SELECT d + INTERVAL 1 DAY FROM days WHERE d < DATE(@to_ts)
), windows AS (
    SELECT GREATEST(CAST(@from_ts AS DATETIME(3)), TIMESTAMP(d, '08:00:00')) AS win_from,
           LEAST(CAST(@to_ts AS DATETIME(3)), TIMESTAMP(d, '20:00:00')) AS win_to
    FROM days
), expected AS (
    SELECT COALESCE(SUM(TIMESTAMPDIFF(SECOND, win_from, win_to)), 0) / 30 AS slots
    FROM windows WHERE win_to > win_from
), machines AS (
    SELECT COUNT(*) AS machine_n FROM cfg_machine WHERE site_id = @site_id
), actual AS (
    SELECT COUNT(DISTINCT machine_id, sample_time) AS actual_n
    FROM dev_sample
    WHERE site_id = @site_id AND sample_time >= @from_ts AND sample_time < @to_ts
      AND TIME(sample_time) >= '08:00:00' AND TIME(sample_time) < '20:00:00'
)
SELECT @site_id AS site_id, actual.actual_n, machines.machine_n,
       expected.slots * machines.machine_n AS expected_n,
       ROUND(100 * actual.actual_n / NULLIF(expected.slots * machines.machine_n, 0), 2) AS coverage_pct
FROM actual CROSS JOIN machines CROSS JOIN expected;