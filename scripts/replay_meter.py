"""
Meter replay: sends rows from the steel plant CSV to AWS IoT Core,
as if a real energy meter were reporting every 15 minutes.

Usage:
    export IOT_ENDPOINT="xxxxxxxx-ats.iot.eu-north-1.amazonaws.com"
    python3 replay_meter.py 96      # send the first 96 readings (1 day)
"""
import csv
import json
import os
import sys
import time

from awscrt import mqtt
from awsiot import mqtt_connection_builder

ENDPOINT = os.environ["IOT_ENDPOINT"]
CLIENT_ID = "steel-plant-01"
TOPIC = "factory/steel-plant-01/energy"

CSV_FILE = "Steel_industry_data.csv"
CERT = "certs/device.pem.crt"
KEY = "certs/private.pem.key"
CA = "certs/AmazonRootCA1.pem"

MAX_ROWS = int(sys.argv[1]) if len(sys.argv) > 1 else 96
DELAY_SECONDS = 0.2  # pause between readings (5 per second)

connection = mqtt_connection_builder.mtls_from_path(
    endpoint=ENDPOINT,
    cert_filepath=CERT,
    pri_key_filepath=KEY,
    ca_filepath=CA,
    client_id=CLIENT_ID,
    clean_session=False,
    keep_alive_secs=30,
)

print(f"Connecting to {ENDPOINT} ...")
connection.connect().result()
print("Connected.")

sent = 0
with open(CSV_FILE, newline="", encoding="utf-8-sig") as f:
    for row in csv.DictReader(f):
        if sent >= MAX_ROWS:
            break
        message = {
            "meter_id": CLIENT_ID,
            "date": row["date"],
            "usage_kwh": float(row["Usage_kWh"]),
            "load_type": row["Load_Type"],
        }
        future, _ = connection.publish(
            topic=TOPIC,
            payload=json.dumps(message),
            qos=mqtt.QoS.AT_LEAST_ONCE,
        )
        future.result()  # wait until IoT Core confirms receipt
        sent += 1
        print(f"{sent:>6}  {message['date']}  {message['usage_kwh']} kWh")
        time.sleep(DELAY_SECONDS)

connection.disconnect().result()
print(f"Done. Sent {sent} readings.")
