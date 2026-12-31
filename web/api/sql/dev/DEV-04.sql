-- DEV-04 故障原因构成：按机器相邻采样比较故障码，进入故障或换码计一次故障。
WITH tagged AS (
    SELECT site_id, machine_id, sample_id, fault_code, sample_time,
           LAG(fault_code) OVER (PARTITION BY machine_id ORDER BY sample_time, sample_id) AS prev_code
    FROM dev_sample WHERE site_id = @site_id
), starts AS (
    SELECT site_id, fault_code, sample_time
    FROM tagged
    WHERE fault_code <> 'NONE' AND (prev_code IS NULL OR prev_code <> fault_code)
)
SELECT site_id, fault_code, COUNT(*) AS fault_n
FROM starts
WHERE sample_time >= @from_ts AND sample_time < @to_ts
GROUP BY site_id, fault_code ORDER BY fault_n DESC, fault_code;