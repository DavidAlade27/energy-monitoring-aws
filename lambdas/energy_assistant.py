import json
import os
import re
import time

import boto3

athena = boto3.client("athena")
bedrock = boto3.client("bedrock-runtime")

BUCKET = os.environ["BUCKET_NAME"]
MODEL_ID = os.environ["MODEL_ID"]
DATABASE = os.environ.get("ATHENA_DATABASE", "energy_db")
OUTPUT = f"s3://{BUCKET}/athena-results/"
MAX_ROWS = int(os.environ.get("MAX_ROWS", "50"))

SCHEMA = """
Table: readings (Athena database energy_db).
One row per 15-minute electricity meter reading for a UK steel plant.
Data covers calendar year 2018 only (2018-01-01 to 2018-12-31).

Columns:
- meter_id        string    always 'steel-plant-01'
- interval_start  timestamp start of the 15-minute interval (UK local time)
- usage_kwh       double    energy used in the interval
- load_type       string    'Light_Load', 'Medium_Load' or 'Maximum_Load'
- tariff_band     string    'peak', 'shoulder' or 'off_peak'
- rate_gbp_per_kwh double   price applied to the interval
- cost_gbp        double    usage_kwh * rate_gbp_per_kwh
- co2_kg          double    usage_kwh * 0.131
- reading_date    string    'YYYY-MM-DD', partition column, same day as interval_start

Tariff (UK time-of-use):
- peak     = Monday-Friday 16:00-19:00, GBP 0.30/kWh
- shoulder = Monday-Friday 07:00-16:00 and 19:00-23:00, GBP 0.22/kWh
- off_peak = Monday-Friday 23:00-07:00 and all weekend, GBP 0.17/kWh
The plant's idle base load is about 300 kWh per day.
"""

SQL_SYSTEM = f"""You write a single Amazon Athena (Trino SQL) query that answers
the user's question about factory energy use.
{SCHEMA}
Rules:
- Use only the readings table.
- Whenever the question is about specific dates, filter on reading_date with
  string comparisons, e.g. reading_date BETWEEN '2018-12-10' AND '2018-12-16'.
  This keeps the data scanned (and the cost) small.
- day_of_week(interval_start) returns 1 = Monday ... 7 = Sunday.
- Weeks run Monday to Sunday: use date_trunc('week', interval_start).
- Aggregate; never list raw 15-minute readings. Return at most {MAX_ROWS} rows.
- Keep one simple result shape. Always include label columns (such as
  reading_date or tariff_band) so every row explains itself. Avoid UNION.
- For "why" or comparison questions, break results down by day
  (reading_date) so unusual days stand out.
- Do ALL arithmetic in SQL. When comparing periods, add the period totals
  to every row with window functions, for example
  SUM(SUM(cost_gbp)) OVER (PARTITION BY date_trunc('week', interval_start))
  AS week_cost_gbp, and the same for kWh.
- Round GBP to 2 decimals and kWh to 1 decimal.
- Return ONLY the SQL query. No explanation, no markdown, no semicolon."""

ANSWER_SYSTEM = """You are an energy analyst explaining results to a UK factory
manager. Answer the question using ONLY the query results provided.
- Be concise: at most about 120 words, in plain sentences.
- Quote only numbers that appear in the results. Never add up, average
  or subtract numbers yourself.
- Point out any single day that is unusually high or low.
- Do NOT guess causes that are not shown in the results (for example weather,
  heating or staffing). If the results cannot explain why, say what extra
  analysis would show it.
- The tariff is known: peak GBP 0.30, shoulder GBP 0.22, off-peak GBP 0.17.
  Any suggestion must be based on these figures.
- Plain text only: no markdown, no asterisks, no bullet symbols.
- If the results are empty, say no matching data was found."""

FORBIDDEN = re.compile(
    r"\b(insert|update|delete|drop|create|alter|merge|grant|revoke|msck|"
    r"unload|call|prepare|execute|vacuum|optimize)\b",
    re.IGNORECASE,
)


def ask_claude(system, prompt, max_tokens):
    response = bedrock.converse(
        modelId=MODEL_ID,
        system=[{"text": system}],
        messages=[{"role": "user", "content": [{"text": prompt}]}],
        inferenceConfig={"maxTokens": max_tokens, "temperature": 0},
    )
    return response["output"]["message"]["content"][0]["text"].strip()


def clean_and_check_sql(text):
    """Strip markdown fences, then refuse anything that is not a single SELECT."""
    sql = re.sub(r"^```(?:sql)?\s*|\s*```$", "", text.strip(), flags=re.IGNORECASE)
    sql = sql.strip().rstrip(";").strip()
    lowered = sql.lower()
    if not (lowered.startswith("select") or lowered.startswith("with")):
        raise ValueError("The generated query is not a SELECT statement.")
    if ";" in sql:
        raise ValueError("Multiple SQL statements are not allowed.")
    if FORBIDDEN.search(sql):
        raise ValueError("The generated query contains a forbidden keyword.")
    return sql


def run_query(sql):
    """Run an Athena query, wait for it, return up to MAX_ROWS rows as dicts."""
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
            raise RuntimeError(status.get("StateChangeReason", state))
        time.sleep(0.5)

    rows = athena.get_query_results(
        QueryExecutionId=query_id, MaxResults=MAX_ROWS + 1
    )["ResultSet"]["Rows"]
    header = [c.get("VarCharValue") for c in rows[0]["Data"]]
    return [dict(zip(header, [c.get("VarCharValue") for c in r["Data"]]))
            for r in rows[1:]]


def lambda_handler(event, context):
    payload = event
    if isinstance(event.get("body"), str):  # ready for API Gateway in Week 6
        payload = json.loads(event["body"])

    question = (payload.get("question") or "").strip()
    if not question or len(question) > 500:
        return {"error": "Send a 'question' between 1 and 500 characters."}

    # 1. Claude writes the SQL
    sql = clean_and_check_sql(ask_claude(SQL_SYSTEM, question, 600))

    # 2. Athena runs it (one automatic fix-and-retry if the SQL fails)
    try:
        rows = run_query(sql)
    except RuntimeError as error:
        fix_prompt = (f"Question: {question}\n\nThis SQL failed:\n{sql}\n\n"
                      f"Athena error: {error}\n\nReturn a corrected query.")
        sql = clean_and_check_sql(ask_claude(SQL_SYSTEM, fix_prompt, 600))
        rows = run_query(sql)

    # 3. Claude explains the result in plain English
    answer_prompt = (f"Question: {question}\n\nSQL used:\n{sql}\n\n"
                     f"Query results (JSON):\n{json.dumps(rows)}")
    answer = ask_claude(ANSWER_SYSTEM, answer_prompt, 400)

    result = {"question": question, "sql": sql, "rows": rows, "answer": answer}
    print(json.dumps(result))
    return result