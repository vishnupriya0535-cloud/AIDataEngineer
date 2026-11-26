import re
import time
import boto3
from datetime import datetime, timedelta
from botocore.exceptions import (ClientError, WaiterError)
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator

# emr_release	= Your selected supported EMR release
# emr_subnet_id	= Your private subnet ID
# emr_service_role =	EMR_DefaultRole
# emr_instance_profile =	EMR_EC2_DefaultRole
# emr_master_instance_type =	m5.xlarge
# emr_core_instance_type =	m5.xlarge
# redshift_workgroup	= Your Serverless workgroup name
# redshift_admin_database	= dev
# redshift_database =	orders_warehouse
# redshift_secret_arn =	Secrets Manager secret ARN
# redshift_s3_role_arn =	Redshift S3 read role ARN

REGION = Variable.get("us-east-1")
BUCKET = Variable.get("ordersdata25")

EMR_RELEASE = Variable.get("emr_release")
EMR_SUBNET = Variable.get("emr_subnet_id")
EMR_SERVICE_ROLE = Variable.get("emr_service_role")
EMR_INSTANCE_PROFILE = Variable.get("emr_instance_profile")

MASTER_TYPE = Variable.get("emr_master_instance_type")
CORE_TYPE = Variable.get("emr_core_instance_type")

REDSHIFT_WORKGROUP = Variable.get("redshift_workgroup")
REDSHIFT_ADMIN_DB = Variable.get("redshift_admin_database")
REDSHIFT_DB = Variable.get("redshift_database")
REDSHIFT_SECRET_ARN = Variable.get("redshift_secret_arn")
REDSHIFT_ROLE_ARN = Variable.get("redshift_s3_role_arn")

SOURCE_KEY_DEFAULT = "s3://ordersdata25/orders/orders_2026-01-01.json"

SCRIPT_PATH = f"s3://ordersdata25/scripts/src/Extractor.py"

TRANSFORMER_PATH = f"s3://ordersdata25/scripts/src/Transformer.py"
LOADER_PATH = f"s3://ordersdata25/scripts/src/Loader.py"

QC_PATH = f"s3://ordersdata25/scripts/util/QueryConstants.py"
STRING_CONSTANTS_PATH = f"s3://ordersdata25/scripts/util/StringConstantUtils.py"

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def get_emr_client():

    return boto3.client(
        "emr",
        region_name=REGION
    )


def get_redshift_client():

    return boto3.client(
        "redshift-data",
        region_name=REGION
    )


def execute_redshift_sql(database, sql):
    client = get_redshift_client()
    response = client.execute_statement(
        WorkgroupName=REDSHIFT_WORKGROUP,
        Database=database,
        SecretArn=REDSHIFT_SECRET_ARN,
        Sql=sql
    )

    statement_id = response["Id"]

    while True:

        result = client.describe_statement(
            Id=statement_id
        )

        status = result["Status"]

        if status == "FINISHED":
            print(f"SQL completed: {statement_id}")
            return statement_id

        if status in ["FAILED", "ABORTED"]:
            raise RuntimeError(
                f"Redshift SQL failed: {result.get('Error')}"
            )

        time.sleep(3)

def get_redshift_result(statement_id):

    client = get_redshift_client()

    return client.get_statement_result(
        Id=statement_id
    )

def run_emr_pyspark(**context):

    emr = get_emr_client()

    # Generate a unique batch ID for this Airflow run
    batch_id = context["ts_nodash"]

    # Allow a source key to be passed when triggering the DAG
    dag_run = context.get("dag_run")

    source_key = SOURCE_KEY_DEFAULT

    if dag_run and dag_run.conf:
        source_key = dag_run.conf.get(
            "source_key",
            SOURCE_KEY_DEFAULT
        )

    # Prevent an arbitrary S3 path from being passed to the job
    if not source_key.startswith("orders/") or ".." in source_key:
        raise ValueError("Invalid source S3 key")

    if not source_key.endswith(".csv"):
        raise ValueError("Source file must be a CSV")

    input_path = f"s3://{BUCKET}/{source_key}"

    output_path = (
        f"s3://{BUCKET}/processed/orders/"
        f"run_id={batch_id}/"
    )

    cluster_id = None

    try:
        print("Creating EMR cluster...")

        cluster_response = emr.run_job_flow(

            Name=f"orders-pipeline-{batch_id}",

            ReleaseLabel=EMR_RELEASE,

            Applications=[
                {"Name": "Spark"}
            ],

            Instances={

                "InstanceGroups": [

                    {
                        "Name": "Master nodes",
                        "Market": "ON_DEMAND",
                        "InstanceRole": "MASTER",
                        "InstanceType": MASTER_TYPE,
                        "InstanceCount": 1
                    },

                    {
                        "Name": "Core nodes",
                        "Market": "ON_DEMAND",
                        "InstanceRole": "CORE",
                        "InstanceType": CORE_TYPE,
                        "InstanceCount": 2
                    }

                ],

                "Ec2SubnetId": EMR_SUBNET,

                "KeepJobFlowAliveWhenNoSteps": True,

                "TerminationProtected": False
            },

            JobFlowRole=EMR_INSTANCE_PROFILE,

            ServiceRole=EMR_SERVICE_ROLE,

            VisibleToAllUsers=True,

            LogUri=f"s3://{BUCKET}/emr-logs/",

            Tags=[
                {
                    "Key": "Project",
                    "Value": "OrdersDataPipeline"
                },
                {
                    "Key": "Environment",
                    "Value": "Development"
                }
            ]
        )

        cluster_id = cluster_response["JobFlowId"]

        print("EMR Cluster ID:", cluster_id)

        print("Waiting for EMR cluster...")

        emr.get_waiter("cluster_running").wait(
            ClusterId=cluster_id,
            WaiterConfig={
                "Delay": 30,
                "MaxAttempts": 60
            }
        )

        print("Submitting PySpark job...")

        step_response = emr.add_job_flow_steps(

            JobFlowId=cluster_id,

            Steps=[

                {
                    "Name": "Orders PySpark ETL",

                    "ActionOnFailure": "CONTINUE",

                    "HadoopJarStep": {

                        "Jar": "command-runner.jar",

                        "Args": [

                            "spark-submit",

                            "--deploy-mode",
                            "cluster",

                            "--py-files",
                            f"{TRANSFORMER_PATH},{LOADER_PATH}",

                            SCRIPT_PATH,

                            input_path,

                            output_path,

                            batch_id
                        ]
                    }
                }
            ]
        )

        step_id = step_response["StepIds"][0]

        print("EMR Step ID:", step_id)

        print("Waiting for PySpark job...")

        emr.get_waiter("step_complete").wait(

            ClusterId=cluster_id,

            StepId=step_id,

            WaiterConfig={
                "Delay": 30,
                "MaxAttempts": 120
            }
        )

        step_details = emr.describe_step(
            ClusterId=cluster_id,
            StepId=step_id
        )

        step_state = step_details["Step"]["Status"]["State"]

        if step_state != "COMPLETED":
            raise RuntimeError(
                f"Spark step finished with state: {step_state}"
            )

        print("PySpark job completed successfully")

        # Return values for downstream Airflow tasks
        return {
            "batch_id": batch_id,
            "output_path": output_path,
            "source_key": source_key
        }

    except Exception:

        print("EMR processing failed")

        if cluster_id:

            try:

                emr.terminate_job_flows(
                    JobFlowIds=[cluster_id]
                )

            except Exception as cleanup_error:

                print(
                    "Could not terminate EMR during failure:",
                    cleanup_error
                )

        raise

    finally:

        if cluster_id:

            try:

                description = emr.describe_cluster(
                    ClusterId=cluster_id
                )

                state = description["Cluster"]["Status"]["State"]

                if state not in [
                    "TERMINATING",
                    "TERMINATED",
                    "TERMINATED_WITH_ERRORS"
                ]:

                    print("Terminating EMR cluster...")

                    emr.terminate_job_flows(
                        JobFlowIds=[cluster_id]
                    )

                    emr.get_waiter("cluster_terminated").wait(
                        ClusterId=cluster_id,
                        WaiterConfig={
                            "Delay": 30,
                            "MaxAttempts": 60
                        }
                    )

                    print("EMR cluster terminated")

            except Exception as cleanup_error:

                # Log cleanup error without hiding original error
                print(
                    "EMR cleanup issue:",
                    cleanup_error
                )
def create_redshift_database():

    check_sql = """
        SELECT datname
        FROM pg_database
        WHERE datname = 'orders_warehouse';
    """

    statement_id = execute_redshift_sql(
        REDSHIFT_ADMIN_DB,
        check_sql
    )

    result = get_redshift_result(statement_id)

    if not result.get("Records"):

        execute_redshift_sql(
            REDSHIFT_ADMIN_DB,
            "CREATE DATABASE orders_warehouse;"
        )

        print("Created orders_warehouse database")

    else:

        print("Database already exists")


def create_redshift_tables():

    execute_redshift_sql(
        REDSHIFT_DB,
        """
        CREATE SCHEMA IF NOT EXISTS sales;
        """
    )

    execute_redshift_sql(
        REDSHIFT_DB,
        """
        CREATE TABLE IF NOT EXISTS sales.orders_stage
        (
            order_id       VARCHAR(50),
            customer_id    VARCHAR(50),
            product_id     VARCHAR(50),
            order_date     DATE,
            quantity       INTEGER,
            price          DECIMAL(18,2),
            city           VARCHAR(100),
            total_amount   DECIMAL(18,2),
            batch_id       VARCHAR(100)
        );
        """
    )

    execute_redshift_sql(
        REDSHIFT_DB,
        """
        CREATE TABLE IF NOT EXISTS sales.orders
        (
            order_id       VARCHAR(50),
            customer_id    VARCHAR(50),
            product_id     VARCHAR(50),
            order_date     DATE,
            quantity       INTEGER,
            price          DECIMAL(18,2),
            city           VARCHAR(100),
            total_amount   DECIMAL(18,2)
        );
        """
    )

    print("Redshift tables created or already exist")

def load_data_to_redshift(**context):

    ti = context["ti"]

    emr_result = ti.xcom_pull(
        task_ids="run_emr_pyspark"
    )

    batch_id = emr_result["batch_id"]
    output_path = emr_result["output_path"]

    # Validate batch ID before using it in SQL
    if not re.fullmatch(r"[A-Za-z0-9_-]+", batch_id):
        raise ValueError("Invalid batch ID")


    execute_redshift_sql(
        REDSHIFT_DB,
        f"""
        DELETE FROM sales.orders_stage
        WHERE batch_id = '{batch_id}';
        """
    )


    copy_sql = f"""
        COPY sales.orders_stage
        FROM '{output_path}'
        IAM_ROLE '{REDSHIFT_ROLE_ARN}'
        FORMAT AS PARQUET;
    """

    execute_redshift_sql(
        REDSHIFT_DB,
        copy_sql
    )


    count_sql = f"""
        SELECT COUNT(*)
        FROM sales.orders_stage
        WHERE batch_id = '{batch_id}';
    """

    statement_id = execute_redshift_sql(
        REDSHIFT_DB,
        count_sql
    )

    count_result = get_redshift_result(
        statement_id
    )

    records = count_result.get("Records", [])

    if not records or not records[0]:
        raise RuntimeError("Unable to read staging record count")

    loaded_count = int(records[0][0]["longValue"])

    print("Records loaded into staging:", loaded_count)

    if loaded_count == 0:
        raise RuntimeError(
            "No records were loaded into Redshift staging"
        )


    merge_sql = f"""
        MERGE INTO sales.orders
        USING (
            SELECT
                order_id,
                customer_id,
                product_id,
                order_date,
                quantity,
                price,
                city,
                total_amount
            FROM sales.orders_stage
            WHERE batch_id = '{batch_id}'
        ) AS source

        ON sales.orders.order_id = source.order_id

        WHEN MATCHED THEN UPDATE SET
            customer_id = source.customer_id,
            product_id = source.product_id,
            order_date = source.order_date,
            quantity = source.quantity,
            price = source.price,
            city = source.city,
            total_amount = source.total_amount

        WHEN NOT MATCHED THEN INSERT (
            order_id,
            customer_id,
            product_id,
            order_date,
            quantity,
            price,
            city,
            total_amount
        )
        VALUES (
            source.order_id,
            source.customer_id,
            source.product_id,
            source.order_date,
            source.quantity,
            source.price,
            source.city,
            source.total_amount
        );
    """

    execute_redshift_sql(
        REDSHIFT_DB,
        merge_sql
    )

    execute_redshift_sql(
        REDSHIFT_DB,
        f"""
        DELETE FROM sales.orders_stage
        WHERE batch_id = '{batch_id}';
        """
    )

    print("Redshift load completed successfully")

def validate_redshift_data():

    sql = """
        SELECT
            COUNT(*) AS total_records,
            COUNT(DISTINCT order_id) AS unique_orders
        FROM sales.orders;
    """

    statement_id = execute_redshift_sql(
        REDSHIFT_DB,
        sql
    )

    result = get_redshift_result(
        statement_id
    )

    print("Final Redshift validation:", result)

    records = result.get("Records", [])

    if not records:
        raise RuntimeError(
            "Redshift validation returned no results"
        )

    total_records = int(records[0][0]["longValue"])
    unique_orders = int(records[0][1]["longValue"])

    if total_records != unique_orders:
        raise RuntimeError(
            "Duplicate order IDs found in target table"
        )

    print("Redshift validation successful")

with DAG(

        dag_id="orders_s3_emr_redshift_pipeline",

        description="S3 to EMR PySpark to Redshift Serverless",

        default_args=DEFAULT_ARGS,

        start_date=datetime(2026, 1, 1),

        schedule=None,

        catchup=False,

        max_active_runs=1,

        tags=[
            "orders",
            "pyspark",
            "emr",
            "redshift"
        ]

) as dag:

    # TASK 1: Create EMR, run PySpark, wait, terminate
    run_emr = PythonOperator(
        task_id="run_emr_pyspark",
        python_callable=run_emr_pyspark
    )

    # TASK 2: Create database if it does not exist
    create_database = PythonOperator(
        task_id="create_redshift_database",
        python_callable=create_redshift_database
    )

    # TASK 3: Create schema and tables
    create_tables = PythonOperator(
        task_id="create_redshift_tables",
        python_callable=create_redshift_tables
    )

    # TASK 4: Load data from processed S3 into Redshift
    load_redshift = PythonOperator(
        task_id="load_data_to_redshift",
        python_callable=load_data_to_redshift
    )

    # TASK 5: Validate target
    validate = PythonOperator(
        task_id="validate_redshift_data",
        python_callable=validate_redshift_data
    )

    # DAG EXECUTION ORDER
run_emr >> create_database >> create_tables  >> load_redshift >> validate