import json
import os
import time
from datetime import datetime, timezone

import boto3

athena = boto3.client("athena")
s3 = boto3.client("s3")

BUCKET = os.environ["BUCKET_NAME"]
DATABASE = os.environ.get("ATHENA_DATABASE", "energy_db")
OUTPUT = f"s3://{BUCKET}/athena-results/"
CACHE_SECONDS = int(os.environ.get("CACHE_SECONDS", "3600"))

# Same waste rules and thresholds as energy_waste_check
IDLE_BASELINE_KWH = float(os.environ.get("IDLE_BASELINE_KWH", "300"))
WEEKEND_ALERT_KWH = float(os.environ.get("WEEKEND_ALERT_KWH", "1000"))
PEAK_SHARE_ALERT = float(os.environ.get("PEAK_SHARE_ALERT", "0.25"))
SPIKE_KWH = float(os.environ.get("SPIKE_KWH", "122.7"))
PEAK_RATE = float(os.environ.get("PEAK_RATE", "0.30"))
OFFPEAK_RATE = float(os.environ.get("OFFPEAK_RATE", "0.17"))

# Kept between warm invocations so repeated page loads don't re-run Athena
_cache = {"at": 0.0, "data": None}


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

    rows = []
    paginator = athena.get_paginator("get_query_results")
    for page in paginator.paginate(QueryExecutionId=query_id):
        rows += page["ResultSet"]["Rows"]
    header = [c.get("VarCharValue") for c in rows[0]["Data"]]
    return [dict(zip(header, [c.get("VarCharValue") for c in r["Data"]]))
            for r in rows[1:]]


def latest_json(prefix):
    """Return the newest JSON file under a prefix (keys sort by date)."""
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        keys += [o["Key"] for o in page.get("Contents", [])
                 if o["Key"].endswith(".json")]
    if not keys:
        return None
    return json.loads(s3.get_object(Bucket=BUCKET, Key=max(keys))["Body"].read())


def build():
    rows = run_query(f"""
        SELECT reading_date,
               SUM(usage_kwh) AS kwh,
               SUM(cost_gbp) AS cost,
               SUM(co2_kg) AS co2,
               SUM(CASE WHEN tariff_band = 'peak' THEN usage_kwh ELSE 0 END) AS peak_kwh,
               SUM(CASE WHEN usage_kwh > {SPIKE_KWH} THEN 1 ELSE 0 END) AS spikes
        FROM readings
        GROUP BY reading_date
        ORDER BY reading_date
    """)

    monthly = {}
    flagged = []
    by_rule = {"weekend running": 0.0, "peak overload": 0.0}
    spike_days = 0
    tot_kwh = tot_cost = tot_co2 = tot_peak = 0.0

    for r in rows:
        day = datetime.strptime(r["reading_date"], "%Y-%m-%d")
        kwh, cost = float(r["kwh"]), float(r["cost"])
        co2, peak_kwh = float(r["co2"]), float(r["peak_kwh"])
        tot_kwh += kwh
        tot_cost += cost
        tot_co2 += co2
        tot_peak += peak_kwh

        m = monthly.setdefault(f"{day:%Y-%m}", {"kwh": 0.0, "cost": 0.0, "co2": 0.0})
        m["kwh"] += kwh
        m["cost"] += cost
        m["co2"] += co2

        saving, rules = 0.0, []
        if day.weekday() >= 5 and kwh > WEEKEND_ALERT_KWH:
            s = (kwh - IDLE_BASELINE_KWH) * OFFPEAK_RATE
            by_rule["weekend running"] += s
            saving += s
            rules.append("weekend running")
        if day.weekday() < 5 and kwh > 0 and peak_kwh / kwh > PEAK_SHARE_ALERT:
            s = peak_kwh * (PEAK_RATE - OFFPEAK_RATE)
            by_rule["peak overload"] += s
            saving += s
            rules.append("peak overload")
        if int(r["spikes"]) > 0:
            spike_days += 1
        if saving > 0:
            flagged.append({"date": r["reading_date"], "day": f"{day:%a %d %b}",
                            "kwh": round(kwh, 1), "rules": rules,
                            "saving_gbp": round(saving, 2)})

    total_saving = sum(by_rule.values())
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "year": {
            "days": len(rows),
            "kwh": round(tot_kwh, 1),
            "cost_gbp": round(tot_cost, 2),
            "co2_tonnes": round(tot_co2 / 1000, 1),
            "blended_p_per_kwh": round(tot_cost / tot_kwh * 100, 2) if tot_kwh else 0,
            "peak_share_pct": round(tot_peak / tot_kwh * 100, 1) if tot_kwh else 0,
        },
        "monthly": [{"month": k, "kwh": round(v["kwh"], 1),
                     "cost_gbp": round(v["cost"], 2),
                     "co2_tonnes": round(v["co2"] / 1000, 2)}
                    for k, v in sorted(monthly.items())],
        "potential_savings": {
            "total_gbp": round(total_saving, 2),
            "by_rule_gbp": {k: round(v, 2) for k, v in by_rule.items()},
            "days_flagged": len(flagged),
            "spike_days": spike_days,
            "top_days": sorted(flagged, key=lambda d: d["saving_gbp"], reverse=True)[:5],
        },
        "latest_forecast": latest_json("processed/forecasts/"),
        "latest_report": latest_json("processed/reports/"),
    }


def lambda_handler(event, context):
    if _cache["data"] is None or time.time() - _cache["at"] > CACHE_SECONDS:
        _cache["data"] = build()
        _cache["at"] = time.time()
    return _cache["data"]
