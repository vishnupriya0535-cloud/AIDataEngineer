import json
import os
import re
import sys
import time

import boto3
from dotenv import load_dotenv
from openai import OpenAI


MODEL = "gpt-4o-mini"
MAX_ROWS = 100
TABLE_NAME = "sales_data"
COLUMNS = (
    "region, country, item_type, sales_channel, order_priority, order_date, "
    "order_id, ship_date, units_sold, unit_price, unit_cost, total_revenue, "
    "total_cost, total_profit"
)


def required_env(name):
    value = os.getenv(name)
    if not value:
        raise ValueError(f"Set {name} in ai/.env or the process environment.")
    return value


def create_redshift_client():
    region = os.getenv("AWS_REGION", "us-east-1")
    return boto3.client("redshift-data", region_name=region)


def generate_sql(client, question):
    response = client.chat.completions.create(
        model=MODEL,
        messages=[
            {
                "role": "system",
                "content": (
                    "Translate the user's question into one read-only Redshift "
                    f"SELECT query against {TABLE_NAME} only. Available columns: "
                    f"{COLUMNS}. Return SQL only, without markdown. Do not query "
                    "system tables or use SQL comments. Include LIMIT 100 or less."
                ),
            },
            {"role": "user", "content": question},
        ],
        temperature=0,
    )
    sql = response.choices[0].message.content
    if not sql:
        raise ValueError("OpenAI returned an empty SQL query.")

    sql = sql.strip()
    if sql.endswith(";"):
        sql = sql[:-1].rstrip()
    if (
        not re.match(r"(?is)^SELECT\b", sql)
        or ";" in sql
        or re.search(r"--|/\*|\*/", sql)
        or re.search(
            r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|GRANT|REVOKE|COPY|"
            r"UNLOAD|CALL|EXECUTE|TRUNCATE)\b",
            sql,
            re.IGNORECASE,
        )
    ):
        raise ValueError("OpenAI generated SQL that is not a single read-only SELECT.")

    relations = re.findall(r"\b(?:FROM|JOIN)\s+([A-Za-z0-9_.\"]+)", sql, re.IGNORECASE)
    allowed_relations = {TABLE_NAME, f"public.{TABLE_NAME}"}
    if not relations or any(
        relation.replace('"', "").lower() not in allowed_relations
        for relation in relations
    ):
        raise ValueError(f"SQL must query only {TABLE_NAME}.")

    limit = re.search(r"\bLIMIT\s+(\d+)\s*$", sql, re.IGNORECASE)
    if limit and int(limit.group(1)) > MAX_ROWS:
        raise ValueError(f"SQL result limit must be {MAX_ROWS} rows or fewer.")
    if not limit:
        sql += f"\nLIMIT {MAX_ROWS}"
    return sql


def execute_query(redshift, sql):
    response = redshift.execute_statement(
        WorkgroupName=required_env("REDSHIFT_WORKGROUP"),
        Database=required_env("REDSHIFT_DATABASE"),
        SecretArn=required_env("REDSHIFT_SECRET_ARN"),
        Sql=sql,
    )
    statement_id = response["Id"]

    while True:
        status = redshift.describe_statement(Id=statement_id)
        if status["Status"] == "FINISHED":
            break
        if status["Status"] in {"FAILED", "ABORTED"}:
            raise RuntimeError(f"Redshift query failed: {status.get('Error', 'unknown error')}")
        time.sleep(1)

    result = redshift.get_statement_result(Id=statement_id)
    columns = [column["name"] for column in result.get("ColumnMetadata", [])]
    rows = []
    while True:
        for record in result.get("Records", []):
            rows.append(
                {
                    column: next(
                        (value.get(key) for key in (
                            "stringValue",
                            "longValue",
                            "doubleValue",
                            "booleanValue",
                        ) if key in value),
                        None,
                    )
                    for column, value in zip(columns, record)
                }
            )
        token = result.get("NextToken")
        if not token:
            break
        result = redshift.get_statement_result(Id=statement_id, NextToken=token)
    return rows


def answer_question(client, question, rows):
    response = client.chat.completions.create(
        model=MODEL,
        messages=[
            {
                "role": "system",
                "content": (
                    "Answer the user's question using only the supplied Redshift "
                    "query results. If the results do not contain enough "
                    "information, say so. Do not invent values."
                ),
            },
            {
                "role": "user",
                "content": (
                    f"Question: {question}\n\nRedshift results: "
                    f"{json.dumps(rows, default=str)}"
                ),
            },
        ],
    )
    answer = response.choices[0].message.content
    if not answer:
        raise ValueError("OpenAI returned an empty answer.")
    return answer


def main():
    load_dotenv(os.path.join(os.path.dirname(__file__), ".env"))
    question = " ".join(sys.argv[1:]).strip()
    if not question:
        raise ValueError('Usage: python ai/enrich.py "your sales question"')

    openai_client = OpenAI(api_key=required_env("OPENAI_API_KEY"))
    sql = generate_sql(openai_client, question)
    rows = execute_query(create_redshift_client(), sql)
    print(answer_question(openai_client, question, rows))


if __name__ == "__main__":
    main()
