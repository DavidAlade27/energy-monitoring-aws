import json
import os
import time
from datetime import datetime

import boto3

athena = boto3.client("athena")
s3 = boto3.client("s3")
sns = boto3.client("sns")

BUCKET = os.environ["BUCKET_NAME"]
TOPIC_ARN = os.environ["SNS_TOPIC_ARN"]
DATABASE = os.environ.get("ATHENA_DATABASE", "energy_db")
OUTPUT = f"s3://{BUCKET}/athena-results/"
METER_ID = "steel-plant-01"

# Waste-rule thresholds (from the Week 3 percentile analysis)
IDLE_BASELINE_KWH = float(os.environ.get("IDLE_BASELINE_KWH", "300"))
WEEKEND_ALERT_KWH = float(os.environ.get("WEEKEND_ALERT_KWH", "1000"))
PEAK_SHARE_ALERT = float(os.environ.get("PEAK_SHARE_ALERT", "0.25"))
SPIKE_KWH = float(os.environ.get("SPIKE_KWH", "122.7"))

# Tariff rates used to put a GBP value on waste
PEAK_RATE = float(os.environ.get("PEAK_RATE", "0.30"))
OFFPEAK_RATE = float(os.environ.get("OFFPEAK_RATE", "0.17"))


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


def latest_date():
    return run_query("SELECT max(reading_date) AS d FROM readings")[0]["d"]


def lambda_handler(event, context):
    day_text = event.get("date") or latest_date()
    day = datetime.strptime(day_text, "%Y-%m-%d")  # also validates the input
    day_key = f"{day:%Y-%m-%d}"
    is_weekend = day.weekday() >= 5

    summary = run_query(f"""
        SELECT COUNT(*) AS readings,
               COALESCE(SUM(usage_kwh), 0) AS kwh,
               COALESCE(SUM(cost_gbp), 0) AS cost,
               COALESCE(SUM(CASE WHEN tariff_band = 'peak'
                                 THEN usage_kwh ELSE 0 END), 0) AS peak_kwh,
               COALESCE(SUM(CASE WHEN usage_kwh > {SPIKE_KWH}
                                 THEN 1 ELSE 0 END), 0) AS spikes,
               COALESCE(MAX(usage_kwh), 0) AS max_kwh
        FROM readings
        WHERE reading_date = '{day_key}'
    """)[0]

    readings = int(summary["readings"])
    if readings == 0:
        print(json.dumps({"date": day_key, "status": "no data"}))
        return {"date": day_key, "status": "no data"}

    kwh = float(summary["kwh"])
    cost = float(summary["cost"])
    peak_kwh = float(summary["peak_kwh"])
    spikes = int(summary["spikes"])
    max_kwh = float(summary["max_kwh"])

    findings = []

    # Rule 1: weekend running
    if is_weekend and kwh > WEEKEND_ALERT_KWH:
        excess = kwh - IDLE_BASELINE_KWH
        findings.append({
            "rule": "weekend_running",
            "detail": (f"Weekend use {kwh:,.0f} kWh vs idle baseline "
                       f"{IDLE_BASELINE_KWH:,.0f} kWh (excess {excess:,.0f} kWh)."),
            "saving_gbp": round(excess * OFFPEAK_RATE, 2),
        })

    # Rule 2: peak overload (weekdays only; weekends have no peak band)
    if not is_weekend and kwh > 0:
        share = peak_kwh / kwh
        if share > PEAK_SHARE_ALERT:
            findings.append({
                "rule": "peak_overload",
                "detail": (f"{share:.0%} of the day's energy ({peak_kwh:,.0f} kWh) "
                           f"was used in the 16:00-19:00 peak window."),
                "saving_gbp": round(peak_kwh * (PEAK_RATE - OFFPEAK_RATE), 2),
            })

    # Rule 3: spikes
    if spikes > 0:
        findings.append({
            "rule": "spikes",
            "detail": (f"{spikes} reading(s) above {SPIKE_KWH} kWh per 15 min; "
                       f"largest {max_kwh:.1f} kWh."),
            "saving_gbp": 0.0,
        })

    total_saving = round(sum(f["saving_gbp"] for f in findings), 2)
    report = {
        "meter_id": METER_ID,
        "date": day_key,
        "readings": readings,
        "kwh": round(kwh, 1),
        "cost_gbp": round(cost, 2),
        "findings": findings,
        "total_potential_saving_gbp": total_saving,
        "emailed": bool(findings),
    }

    s3.put_object(
        Bucket=BUCKET,
        Key=f"processed/alerts/reading_date={day_key}/waste_check.json",
        Body=json.dumps(report),
        ContentType="application/json",
    )

    if findings:
        lines = [
            f"Energy waste digest - {day:%A %d %B %Y} ({METER_ID})",
            "",
            f"Day total: {kwh:,.0f} kWh, cost £{cost:,.2f}",
            "",
            "Findings:",
        ]
        for i, f in enumerate(findings, 1):
            lines.append(f"{i}. {f['rule'].replace('_', ' ').upper()}: {f['detail']}")
            if f["saving_gbp"]:
                lines.append(f"   Potential saving: £{f['saving_gbp']:,.2f}")
        lines += ["", f"Total potential saving today: £{total_saving:,.2f}"]

        sns.publish(
            TopicArn=TOPIC_ARN,
            Subject=f"Energy waste alert {day_key}: up to GBP {total_saving:,.0f} saving",
            Message="\n".join(lines),
        )

    print(json.dumps(report))
    return report
