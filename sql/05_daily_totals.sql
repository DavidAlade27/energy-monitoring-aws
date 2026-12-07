-- Daily energy, cost and CO2 from the processed pipeline output
SELECT reading_date,
       COUNT(*)                 AS readings,
       ROUND(SUM(usage_kwh), 1) AS kwh,
       ROUND(SUM(cost_gbp), 2)  AS cost_gbp,
       ROUND(SUM(co2_kg), 1)    AS co2_kg
FROM readings
GROUP BY reading_date
ORDER BY reading_date;
