import json
import os
import time
from datetime import datetime, timedelta

import boto3

athena = boto3.client("athena")
s3 = boto3.client("s3")

BUCKET = os.environ["BUCKET_NAME"]
MODEL_KEY = os.environ.get("MODEL_KEY", "models/forecast_model.json")
DATABASE = os.environ.get("ATHENA_DATABASE", "energy_db")
OUTPUT = f"s3://{BUCKET}/athena-results/"
METER_ID = "steel-plant-01"

# Loaded once per Lambda environment (reused on warm starts)
MODEL = json.loads(
    s3.get_object(Bucket=BUCKET, Key=MODEL_KEY)["Body"].read())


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


def predict_kwh(day, lag7, lag14):
    """Apply the linear model: day-of-week base + weighted weekly lags."""
    c = MODEL["coefficients"]
    kwh = c[f"dow_{day.weekday()}"] + c["lag7"] * lag7 + c["lag14"] * lag14
    return max(kwh, 0.0)


def lambda_handler(event, context):
    # Forecast the 7 days after "as_of" (default: the latest Sunday in the
    # data, so forecasts always cover a whole Monday-Sunday week)
    if event.get("as_of"):
        as_of = datetime.strptime(event["as_of"], "%Y-%m-%d")  # validates input
    else:
        latest = datetime.strptime(run_query(
            "SELECT max(reading_date) AS d FROM readings")[0]["d"], "%Y-%m-%d")
        as_of = latest - timedelta(days=(latest.weekday() - 6) % 7)
    history_start = as_of - timedelta(days=13)

    rows = run_query(f"""
        SELECT reading_date, SUM(usage_kwh) AS kwh
        FROM readings
        WHERE reading_date BETWEEN '{history_start:%Y-%m-%d}' AND '{as_of:%Y-%m-%d}'
        GROUP BY reading_date
    """)
    actual = {r["reading_date"]: float(r["kwh"]) for r in rows}

    if len(actual) < 14:
        raise ValueError(
            f"Need 14 days of history ending {as_of:%Y-%m-%d}, found {len(actual)}.")

    days = []
    for h in range(1, 8):
        day = as_of + timedelta(days=h)
        lag7 = actual[f"{day - timedelta(days=7):%Y-%m-%d}"]
        lag14 = actual[f"{day - timedelta(days=14):%Y-%m-%d}"]
        kwh = predict_kwh(day, lag7, lag14)
        rate = MODEL["rate_gbp_per_kwh_by_dow"][str(day.weekday())]
        days.append({
            "date": f"{day:%Y-%m-%d}",
            "day": f"{day:%A}",
            "forecast_kwh": round(kwh, 1),
            "forecast_cost_gbp": round(kwh * rate, 2),
        })

    forecast = {
        "meter_id": METER_ID,
        "as_of": f"{as_of:%Y-%m-%d}",
        "week_start": days[0]["date"],
        "week_end": days[-1]["date"],
        "forecast_week_kwh": round(sum(d["forecast_kwh"] for d in days), 1),
        "forecast_week_cost_gbp": round(sum(d["forecast_cost_gbp"] for d in days), 2),
        "days": days,
        "model": MODEL["model"],
        "model_test_mae_kwh": MODEL["test_mae_kwh"],
    }

    s3.put_object(
        Bucket=BUCKET,
        Key=f"processed/forecasts/as_of={as_of:%Y-%m-%d}/forecast.json",
        Body=json.dumps(forecast),
        ContentType="application/json",
    )

    print(json.dumps(forecast))
    return forecast
