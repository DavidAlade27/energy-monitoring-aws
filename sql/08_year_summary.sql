-- One-row summary of everything the pipeline has processed
SELECT COUNT(DISTINCT reading_date) AS days,
       COUNT(*)                     AS readings,
       ROUND(SUM(usage_kwh))        AS total_kwh,
       ROUND(SUM(cost_gbp))         AS total_cost_gbp,
       ROUND(SUM(co2_kg) / 1000, 1) AS co2_tonnes
FROM readings;
