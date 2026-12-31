-- DEV-07 修复后复发率：修复结束（REPAIR 后首个 IDLE/RUN 采样）起观察满 24 小时的修复为分母，
-- 24 小时内同机同码再次出现 FAULT 的为分子；观察不足 24 小时单列。
WITH ordered AS (
    SELECT site_id, machine_id, sample_id, state, fault_code, sample_time,
           LAG(state) OVER (PARTITION BY machine_id ORDER BY sample_time, sample_id) AS prev_state,
           LAG(fault_code) OVER (PARTITION BY machine_id ORDER BY sample_time, sample_id) AS prev_code,
           MAX(sample_time) OVER (PARTITION BY machine_id) AS last_seen
    FROM dev_sample WHERE site_id = @site_id
), repairs AS (
    SELECT machine_id, sample_time AS repair_end, prev_code AS fault_code, last_seen
    FROM ordered
    WHERE state IN ('IDLE','RUN') AND prev_state = 'REPAIR'
      AND sample_time >= @from_ts AND sample_time < @to_ts
), judged AS (
    SELECT r.machine_id, r.repair_end,
           (r.last_seen >= r.repair_end + INTERVAL 24 HOUR) AS observed,
           EXISTS (
               SELECT 1 FROM dev_sample f
               WHERE f.site_id = @site_id AND f.machine_id = r.machine_id
                 AND f.state = 'FAULT' AND f.fault_code = r.fault_code
                 AND f.sample_time > r.repair_end
                 AND f.sample_time <= r.repair_end + INTERVAL 24 HOUR
           ) AS recurred
    FROM repairs r
)
SELECT @site_id AS site_id,
       COALESCE(SUM(observed), 0) AS repair_obs_n,
       COALESCE(SUM(observed AND recurred), 0) AS recur_n,
       ROUND(100 * SUM(observed AND recurred) / NULLIF(SUM(observed), 0), 2) AS recur_pct,
       COALESCE(SUM(NOT observed), 0) AS missing_obs_n
FROM judged;