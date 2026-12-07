import json
import os
from datetime import datetime, timedelta

import boto3

s3 = boto3.client("s3")
BUCKET = os.environ["BUCKET_NAME"]

RATES = {
    "peak": float(os.environ.get("PEAK_RATE", "0.30")),
    "shoulder": float(os.environ.get("SHOULDER_RATE", "0.22")),
    "off_peak": float(os.environ.get("OFFPEAK_RATE", "0.17")),
}
CO2_KG_PER_KWH = float(os.environ.get("CO2_KG_PER_KWH", "0.131"))


def get_band(ts):
    if ts.weekday() >= 5:
        return "off_peak"
    if 16 <= ts.hour <= 18:
        return "peak"
    if 7 <= ts.hour <= 22:
        return "shoulder"
    return "off_peak"


def lambda_handler(event, context):
    reading_end = datetime.strptime(event["date"], "%d/%m/%Y %H:%M")
    # The dataset stamps each day's last reading as 00:00 of the SAME date,
    # so 00:00 means midnight at the end of that day.
    if reading_end.hour == 0 and reading_end.minute == 0:
        reading_end += timedelta(days=1)
    ts = reading_end - timedelta(minutes=15)
    kwh = float(event["usage_kwh"])
    band = get_band(ts)
    meter_id = event.get("meter_id", "steel-plant-01")

    result = {
        "meter_id": meter_id,
        "interval_start": ts.strftime("%Y-%m-%d %H:%M:%S"),
        "usage_kwh": kwh,
        "load_type": event.get("load_type"),
        "tariff_band": band,
        "rate_gbp_per_kwh": RATES[band],
        "cost_gbp": round(kwh * RATES[band], 4),
        "co2_kg": round(kwh * CO2_KG_PER_KWH, 4),
    }

    key = (
        f"processed/readings/reading_date={ts:%Y-%m-%d}/"
        f"{meter_id}_{ts:%H%M}.json"
    )
    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(result),
        ContentType="application/json",
    )

    print(json.dumps({"saved_to": key, **result}))
    return {"saved_to": key, **result}
