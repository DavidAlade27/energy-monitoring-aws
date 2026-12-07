import json
import os
import time
from datetime import datetime, timedelta

import boto3

athena = boto3.client("athena")
bedrock = boto3.client("bedrock-runtime")
lambda_client = boto3.client("lambda")
s3 = boto3.client("s3")
sns = boto3.client("sns")

BUCKET = os.environ["BUCKET_NAME"]
MODEL_ID = os.environ["MODEL_ID"]
TOPIC_ARN = os.environ["SNS_TOPIC_ARN"]
FORECAST_FUNCTION = os.environ.get("FORECAST_FUNCTION", "energy_forecast")
DATABASE = os.environ.get("ATHENA_DATABASE", "energy_db")
OUTPUT = f"s3://{BUCKET}/athena-results/"
METER_ID = "steel-plant-01"

# Same waste rules and thresholds as energy_waste_check
IDLE_BASELINE_KWH = float(os.environ.get("IDLE_BASELINE_KWH", "300"))
WEEKEND_ALERT_KWH = float(os.environ.get("WEEKEND_ALERT_KWH", "1000"))
PEAK_SHARE_ALERT = float(os.environ.get("PEAK_SHARE_ALERT", "0.25"))
SPIKE_KWH = float(os.environ.get("SPIKE_KWH", "122.7"))
PEAK_RATE = float(os.environ.get("PEAK_RATE", "0.30"))
OFFPEAK_RATE = float(os.environ.get("OFFPEAK_RATE", "0.17"))

REPORT_SYSTEM = """You write a short weekly electricity report email for the
manager of a UK steel plant. You are given a JSON object of facts.
Rules:
- Use ONLY numbers that appear in the facts. Never add, subtract, average or
  otherwise calculate new numbers yourself.
- Do not guess causes that the facts do not show.
- Use "saving" only for waste findings. If actual cost is below forecast,
  say "below forecast", not "saving".
- Do not extrapolate: never say weekly, monthly or yearly savings unless the
  facts state them, and only link a day to the rule it actually triggered.
- Plain text only: no markdown, no asterisks, no bullet symbols.
- About 200 words, in this order, each part starting with its label:
  Headline: one sentence with the week's total cost.
  Last week vs forecast: actual against forecast cost and the difference
  (skip if no forecast is given).
  Waste found: each finding with its day and potential saving, then the total
  potential saving (say "No waste rules were triggered" if there are none).
  Next week: the forecast kWh and cost (skip if not given).
  Recommended action: one practical step based on the findings."""


def run_query(sql):
    """Run an Athena query, wait for it to finish, return rows as dicts."""
    query_id = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": DATABASE},
        ResultConfiguration={"OutputLocation": OUTPUT},
    )["QueryExecutionId"]

    while True:
        status = athena.get_query_execution(QueryExecutionId=query_id)[
            "QueryExecution"]["Status"]
        state = status["State"]
        if state == "SUCCEEDED":
            break
        if state in ("FAILED", "CANCELLED"):
            raise RuntimeError(
                f"Athena query {state}: {status.get('StateChangeReason', '')}")
        time.sleep(0.5)

    rows = athena.get_query_results(QueryExecutionId=query_id)[
        "ResultSet"]["Rows"]
    header = [c.get("VarCharValue") for c in rows[0]["Data"]]
    return [dict(zip(header, [c.get("VarCharValue") for c in r["Data"]]))
            for r in rows[1:]]


def get_forecast(as_of):
    """Ask the forecast Lambda for the 7 days after as_of (None if it fails)."""
    response = lambda_client.invoke(
        FunctionName=FORECAST_FUNCTION,
        InvocationType="RequestResponse",
        Payload=json.dumps({"as_of": as_of}).encode(),
    )
    body = json.loads(response["Payload"].read())
    if response.get("FunctionError"):
        print(json.dumps({"forecast_error": body, "as_of": as_of}))
        return None
    return body


def ask_claude(facts):
    response = bedrock.converse(
        modelId=MODEL_ID,
        system=[{"text": REPORT_SYSTEM}],
        messages=[{"role": "user",
                   "content": [{"text": json.dumps(facts, indent=2)}]}],
        inferenceConfig={"maxTokens": 700, "temperature": 0},
    )
    return response["output"]["message"]["content"][0]["text"].strip()


def pick_week(event):
    """Return (Monday, Sunday) of the week to report on."""
    if event.get("week_start"):
        start = datetime.strptime(event["week_start"], "%Y-%m-%d")
        if start.weekday() != 0:
            raise ValueError("week_start must be a Monday.")
    else:
        latest = datetime.strptime(
            run_query("SELECT max(reading_date) AS d FROM readings")[0]["d"],
            "%Y-%m-%d")
        last_sunday = latest - timedelta(days=(latest.weekday() - 6) % 7)
        start = last_sunday - timedelta(days=6)
    return start, start + timedelta(days=6)


def lambda_handler(event, context):
    start, end = pick_week(event)

    # 1. Actual daily figures for the week (all sums done by Athena)
    rows = run_query(f"""
        SELECT reading_date,
               SUM(usage_kwh) AS kwh,
               SUM(cost_gbp) AS cost,
               SUM(co2_kg) AS co2,
               SUM(CASE WHEN tariff_band = 'peak' THEN usage_kwh ELSE 0 END) AS peak_kwh,
               SUM(CASE WHEN usage_kwh > {SPIKE_KWH} THEN 1 ELSE 0 END) AS spikes,
               MAX(usage_kwh) AS max_kwh
        FROM readings
        WHERE reading_date BETWEEN '{start:%Y-%m-%d}' AND '{end:%Y-%m-%d}'
        GROUP BY reading_date
        ORDER BY reading_date
    """)
    if not rows:
        return {"week_start": f"{start:%Y-%m-%d}", "status": "no data"}

    daily, findings = [], []
    for r in rows:
        day = datetime.strptime(r["reading_date"], "%Y-%m-%d")
        kwh, cost = float(r["kwh"]), float(r["cost"])
        peak_kwh, spikes = float(r["peak_kwh"]), int(r["spikes"])
        label = f"{day:%A %d %B}"
        daily.append({"date": r["reading_date"], "day": label,
                      "kwh": round(kwh, 1), "cost_gbp": round(cost, 2)})

        # 2. The same three waste rules as the daily waste check
        if day.weekday() >= 5 and kwh > WEEKEND_ALERT_KWH:
            excess = kwh - IDLE_BASELINE_KWH
            findings.append({"day": label, "rule": "weekend running",
                             "detail": f"{kwh:,.0f} kWh vs idle baseline {IDLE_BASELINE_KWH:,.0f} kWh",
                             "saving_gbp": round(excess * OFFPEAK_RATE, 2)})
        if day.weekday() < 5 and kwh > 0 and peak_kwh / kwh > PEAK_SHARE_ALERT:
            findings.append({"day": label, "rule": "peak overload",
                             "detail": f"{peak_kwh / kwh:.0%} of the day's energy in the 16:00-19:00 peak",
                             "saving_gbp": round(peak_kwh * (PEAK_RATE - OFFPEAK_RATE), 2)})
        if spikes > 0:
            findings.append({"day": label, "rule": "spikes",
                             "detail": f"{spikes} reading(s) above {SPIKE_KWH} kWh; largest {float(r['max_kwh']):.1f} kWh",
                             "saving_gbp": 0.0})

    week_kwh = round(sum(float(r["kwh"]) for r in rows), 1)
    week_cost = round(sum(float(r["cost"]) for r in rows), 2)
    week_co2_t = round(sum(float(r["co2"]) for r in rows) / 1000, 2)
    busiest = max(daily, key=lambda d: d["kwh"])

    # 3. Forecast for this week (made the Sunday before) and for next week
    this_fc = get_forecast(f"{start - timedelta(days=1):%Y-%m-%d}")
    next_fc = get_forecast(f"{end:%Y-%m-%d}")

    facts = {
        "meter_id": METER_ID,
        "week": f"Monday {start:%d %B %Y} to Sunday {end:%d %B %Y}",
        "actual_week_kwh": week_kwh,
        "actual_week_cost_gbp": week_cost,
        "actual_week_co2_tonnes": week_co2_t,
        "busiest_day": busiest,
        "daily": daily,
        "waste_findings": findings,
        "total_potential_saving_gbp": round(sum(f["saving_gbp"] for f in findings), 2),
    }
    if this_fc:
        diff = round(week_cost - this_fc["forecast_week_cost_gbp"], 2)
        facts["forecast_week_cost_gbp"] = this_fc["forecast_week_cost_gbp"]
        facts["actual_minus_forecast_gbp"] = diff
        facts["actual_minus_forecast_pct"] = round(
            diff / this_fc["forecast_week_cost_gbp"] * 100, 1)
    if next_fc:
        facts["next_week"] = (f"{next_fc['week_start']} to {next_fc['week_end']}")
        facts["next_week_forecast_kwh"] = next_fc["forecast_week_kwh"]
        facts["next_week_forecast_cost_gbp"] = next_fc["forecast_week_cost_gbp"]

    # 4. Claude writes the email from the facts
    report_text = ask_claude(facts)

    s3.put_object(
        Bucket=BUCKET,
        Key=f"processed/reports/week_start={start:%Y-%m-%d}/report.json",
        Body=json.dumps({"facts": facts, "report": report_text}),
        ContentType="application/json",
    )
    sns.publish(
        TopicArn=TOPIC_ARN,
        Subject=f"Weekly energy report w/c {start:%d %b %Y}: GBP {week_cost:,.0f}",
        Message=report_text,
    )

    result = {"week_start": f"{start:%Y-%m-%d}", "facts": facts, "report": report_text}
    print(json.dumps(result))
    return result