# AI Energy & Carbon Monitoring for Factories (AWS, serverless)

An end-to-end AWS system that turns 15-minute factory electricity meter data into **cost, carbon, waste alerts, forecasts and plain-English AI reports**, priced on a realistic 2026 UK time-of-use business tariff.

**Live dashboard:** https://d1dttsvs6q5o92.cloudfront.net

> Built by an engineer with an MSc in industrial & production engineering (modelling electrical energy usage and cost) and hands-on manufacturing experience, to show how cloud systems can cut factory energy costs.

---

## Headline results (one year of data, 35,040 readings)

| Metric | Result |
|---|---|
| Annual electricity cost (2026 UK time-of-use tariff) | **£216,803** for 959.6 MWh (blended 22.6p/kWh) |
| Carbon (UK grid factor 0.131 kg CO₂e/kWh) | **125.7 t CO₂e** |
| Peak window (Mon–Fri 16:00–19:00) | 9% of the week's hours, 18% of energy, **24% of the bill** |
| Potential savings identified by the waste rules | **Up to £16,506/yr (7.6% of the bill)**: £13,620 weekend running, £2,886 peak overload, across 73 flagged days |
| Weekly forecast accuracy | ~13% average weekly error on normal weeks; 15% better than a "same day last week" baseline on daily error |
| Pipeline validation | Daily totals after IoT → Lambda → S3 → Athena match the source data **exactly** |

"Up to" because the savings figure assumes all flagged weekend running was avoidable and all flagged peak load was shiftable.

---

## Architecture

```mermaid
flowchart LR
  M[Meter replay<br/>Python] -->|MQTT + X.509 cert| IOT[AWS IoT Core]
  IOT -->|IoT rule| P[Lambda<br/>tariff, cost, CO2]
  P --> S3[(S3 data lake<br/>partitioned by day)]
  S3 --- G[Glue Data Catalog]
  G --- A[Athena]
  EB[EventBridge Scheduler] --> W[Lambda<br/>daily waste check]
  EB --> F[Lambda<br/>weekly forecast]
  EB --> R[Lambda<br/>weekly AI report]
  W --> A
  F --> A
  R --> A
  R -->|invokes| F
  R --> BR[Bedrock<br/>Claude Haiku]
  W --> SNS[SNS email]
  R --> SNS
  U[Browser] --> CF[CloudFront HTTPS]
  CF -->|Origin Access Control| D[(Private S3<br/>dashboard)]
  U --> API[API Gateway<br/>throttled, CORS-locked]
  API --> DD[Lambda<br/>dashboard data]
  API --> AS[Lambda<br/>AI assistant]
  DD --> A
  AS --> A
  AS --> BR
```

| Layer | Services | What happens |
|---|---|---|
| Ingest | IoT Core, Lambda | A script replays the meter CSV as a live device. Each reading is priced (peak / shoulder / off-peak), its CO₂ is calculated, and it is saved to S3. |
| Data lake | S3, Glue, Athena | JSON files partitioned by day; Athena table with **partition projection** (no crawler runs). |
| Waste detection | Lambda, Athena, SNS | Three rules with thresholds taken from the data (percentiles): weekend running, peak overload, spikes. One digest email per day. |
| Forecasting | Lambda, S3 | Linear regression trained in Colab, exported as JSON coefficients and applied inside Lambda. **No SageMaker endpoint.** |
| AI | Bedrock (Claude Haiku 4.5) | Text-to-SQL assistant, plus an automated Monday report email. |
| Scheduling | EventBridge Scheduler | Waste check daily at 07:00, forecast Monday 06:00, AI report Monday 06:30 (Europe/London). |
| Dashboard | CloudFront, S3, API Gateway, Lambda | HTTPS static site with a private bucket; HTTP API with `/dashboard` and `/ask` routes. |

---

## UK tariff model

Based on UK distribution network red / amber / green time bands (UK Power Networks, Eastern):

| Band | When | Rate |
|---|---|---|
| Peak | Mon–Fri 16:00–19:00 | 30p/kWh |
| Shoulder | Mon–Fri 07:00–16:00, 19:00–23:00 | 22p/kWh |
| Off-peak | Mon–Fri 23:00–07:00, all weekend | 17p/kWh |

Excludes VAT, Climate Change Levy and standing charges; bank holidays are treated as weekdays. Rates and the carbon factor are Lambda environment variables, so they can change without a code change.

---

## Design decisions

- **Serverless, pay-per-use only.** No EC2, no always-on database, no SageMaker endpoint, no scheduled Glue jobs. Logs expire after 7 days; Athena results expire after 7 days (S3 lifecycle rule); AWS Budgets alerts at $1, $5 and $25.
- **Least-privilege IAM.** Each Lambda has its own inline policy (see `iam/`). For example, the processing Lambda can only `PutObject` into `processed/`, and the AI assistant can only *read* processed readings.
- **Idempotent writes.** File names come from meter + timestamp, so a re-sent reading overwrites instead of duplicating.
- **Partition pruning.** A one-day query scans ~20 KB instead of the whole data set.
- **Daily digest instead of per-reading alerts,** to avoid alert fatigue.
- **Reuse over duplication.** The weekly report Lambda invokes the forecast Lambda rather than copying its logic.
- **Caching.** The dashboard API caches its result for an hour, so page loads don't re-run Athena.
- **Secure front door.** CloudFront with Origin Access Control (the bucket is fully private), HTTPS enforced, API CORS restricted to the dashboard origin, and API throttling to cap Bedrock spend.

---

## Treating the language model as an untrusted component

The AI features were tested against questions with known answers. Four failure modes were found and fixed:

| Failure found | Fix |
|---|---|
| Invented causes ("winter heating") not in the data | Prompt rule: explain only what the results show; say what further analysis would be needed |
| Fragile SQL (a `UNION` lost the band labels) | Prompt rules: one result shape, always include label columns |
| **Wrong totals** when the model added up rows itself | All arithmetic moved into SQL (window functions) and Python; the model may only quote numbers it is given |
| Over-claiming ("£291 *weekly*" from one Sunday) | Prompt rule: no extrapolation; link each day only to the rule it triggered |

Guardrails: SELECT-only and single-statement checks on generated SQL, read-only IAM, a 500-character question limit, and API throttling.

---

## Known limitations and next steps

- **Holidays.** The forecast doesn't know about shutdowns (Christmas week was over-forecast by 46%). Next: add a UK bank-holiday feature.
- **Static data.** The 2018 data set is replayed, so the schedules re-process the latest available week; with a live meter they would move forward automatically.
- **Single site / single meter.** Topics (`factory/+/energy`) and partitions already allow more meters.
- **Savings are an upper bound** until validated with the plant's production schedule.

---

## Repository layout

```
lambdas/      energy_process_reading, energy_waste_check, energy_forecast,
              energy_assistant, energy_weekly_report, energy_dashboard_data
scripts/      replay_meter.py (publishes CSV rows to IoT Core)
model/        forecast_model.json (coefficients) and the training notebook
sql/          Athena queries: table definition, validation, analysis
iam/          IAM and bucket policies (account IDs replaced with placeholders)
dashboard/    index.html (set API_URL to your API Gateway invoke URL)
```

## Reproducing it

1. Download the data set (below) and upload the CSV to `s3://<bucket>/raw/steel_energy/`.
2. Create the Glue database `energy_db` and the `readings` table (`sql/04_create_readings_table.sql`).
3. Deploy the Lambdas (Python 3.14, arm64) with the environment variables named in each file, and attach the matching policy from `iam/`.
4. Create the IoT thing, its certificate and `iot_device_policy.json`, plus an IoT rule `SELECT * FROM 'factory/+/energy'` that targets `energy_process_reading`.
5. Run `scripts/replay_meter.py` with `IOT_ENDPOINT` set.
6. Add the EventBridge schedules, the HTTP API routes and the CloudFront distribution.

Certificates, keys and the data file are excluded by `.gitignore`.

## Data

V E Sathishkumar, M Lee, J Lim, Y Kim, C Shin, J Park, Y Cho, *Steel Industry Energy Consumption*, UCI Machine Learning Repository (CC BY 4.0): https://archive.ics.uci.edu/dataset/851/steel+industry+energy+consumption

## Author

David Alade · [LinkedIn](https://www.linkedin.com/in/www.linkedin.com/in/david-alade-36887b182) · AWS Certified Solutions Architect – Associate
