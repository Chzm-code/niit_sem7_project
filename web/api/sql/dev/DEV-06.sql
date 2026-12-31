-- DEV-06 维修响应时长：配对每个故障段首次故障与随后首次进入维修时刻，平均分钟数；未维修单列。
WITH ordered AS (
    SELECT site_id, machine_id, sample_id, state, fault_code, sample_time,
           LAG(fault_code) OVER (PARTITION BY machine_id ORDER BY sample_time, sample_id) AS prev_code
    FROM dev_sample WHERE site_id = @site_id
), marked AS (
    SELECT machine_id, state, fault_code, sample_time,
           SUM(CASE WHEN fault_code <> 'NONE' AND (prev_code IS NULL OR prev_code <> fault_code)
                    THEN 1 ELSE 0 END)
               OVER (PARTITION BY machine_id ORDER BY sample_time, sample_id ROWS UNBOUNDED PRECEDING) AS episode
    FROM ordered
), episodes AS (
    SELECT machine_id, episode,
           MIN(sample_time) AS fault_start,
           MIN(CASE WHEN state = 'REPAIR' THEN sample_time END) AS repair_start
    FROM marked
    WHERE episode > 0 AND fault_code <> 'NONE'
    GROUP BY machine_id, episode
)
SELECT @site_id AS site_id,
       COUNT(repair_start) AS repaired_n,
       ROUND(AVG(CASE WHEN repair_start IS NOT NULL
                      THEN TIMESTAMPDIFF(MICROSECOND, fault_start, repair_start) END) / 60000000, 4) AS repair_min,
       COALESCE(SUM(repair_start IS NULL), 0) AS unrepaired_n
FROM episodes
WHERE fault_start >= @from_ts AND fault_start < @to_ts;