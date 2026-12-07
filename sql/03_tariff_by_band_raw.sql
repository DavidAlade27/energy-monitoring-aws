-- Annual cost by UK time-of-use band (peak 30p, shoulder 22p, off-peak 17p)
-- and UK carbon (0.131 kg CO2e/kWh), calculated from the raw table.
-- Note: does not include the midnight-label fix; costs are unaffected
-- because 23:45 is off-peak on every day.
WITH t AS (
  SELECT usage_kwh,
         date_parse("date", '%d/%m/%Y %H:%i') - INTERVAL '15' MINUTE AS ts
  FROM steel_energy
),
b AS (
  SELECT usage_kwh,
    CASE
      WHEN day_of_week(ts) >= 6 THEN 'off_peak'
      WHEN hour(ts) BETWEEN 16 AND 18 THEN 'peak'
      WHEN hour(ts) BETWEEN 7 AND 22 THEN 'shoulder'
      ELSE 'off_peak'
    END AS band
  FROM t
)
SELECT band,
       ROUND(SUM(usage_kwh)) AS kwh,
       ROUND(SUM(usage_kwh * CASE band WHEN 'peak' THEN 0.30
                                       WHEN 'shoulder' THEN 0.22
                                       ELSE 0.17 END)) AS cost_gbp,
       ROUND(SUM(usage_kwh) * 0.131 / 1000, 1) AS co2_tonnes_uk
FROM b
GROUP BY band
ORDER BY cost_gbp DESC;
