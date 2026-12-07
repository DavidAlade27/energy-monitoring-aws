-- Athena table over the Lambda output, with partition projection
-- (new day folders are recognised automatically; no crawler needed)
CREATE EXTERNAL TABLE energy_db.readings (
  meter_id string,
  interval_start timestamp,
  usage_kwh double,
  load_type string,
  tariff_band string,
  rate_gbp_per_kwh double,
  cost_gbp double,
  co2_kg double
)
PARTITIONED BY (reading_date string)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://energy-datalake-davos-2026/processed/readings/'
TBLPROPERTIES (
  'projection.enabled' = 'true',
  'projection.reading_date.type' = 'date',
  'projection.reading_date.format' = 'yyyy-MM-dd',
  'projection.reading_date.range' = '2018-01-01,2018-12-31',
  'projection.reading_date.interval' = '1',
  'projection.reading_date.interval.unit' = 'DAYS',
  'storage.location.template' = 's3://energy-datalake-davos-2026/processed/readings/reading_date=${reading_date}'
);
