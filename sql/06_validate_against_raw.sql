-- Daily kWh straight from the raw CSV, with the midnight-label fix,
-- to compare against 05_daily_totals.sql (values should match exactly)
WITH t AS (
  SELECT usage_kwh, date_parse("date", '%d/%m/%Y %H:%i') AS d
  FROM steel_energy
),
f AS (
  SELECT usage_kwh,
         (CASE WHEN hour(d) = 0 AND minute(d) = 0
               THEN d + INTERVAL '1' DAY ELSE d END) - INTERVAL '15' MINUTE AS ts
  FROM t
)
SELECT date(ts) AS day, COUNT(*) AS readings, ROUND(SUM(usage_kwh), 1) AS kwh
FROM f
WHERE date(ts) BETWEEN DATE '2018-01-01' AND DATE '2018-01-07'
GROUP BY 1
ORDER BY 1;
