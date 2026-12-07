-- One day's cost by tariff band; scans only that day's folder
SELECT tariff_band, ROUND(SUM(cost_gbp), 2) AS cost_gbp
FROM readings
WHERE reading_date = '2018-01-03'
GROUP BY tariff_band;
