-- Monthly energy and CO2 from the raw CSV table
SELECT
  date_trunc('month', date_parse("date", '%d/%m/%Y %H:%i')) AS month,
  ROUND(SUM(usage_kwh)) AS total_kwh,
  ROUND(SUM(co2_tco2), 2) AS total_co2_t
FROM steel_energy
GROUP BY 1
ORDER BY 1;
