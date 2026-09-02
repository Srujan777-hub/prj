"""
Production Apache Airflow Orchestration DAG: Real-Time E-Commerce Data Platform
Manages end-to-end data pipeline operations:
Ingestion Check -> PySpark Bronze to Silver -> PySpark Silver to Gold -> Warehouse Sync -> dbt Build -> dbt Test -> DLQ Audit Assertions.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator


default_args = {
    'owner': 'data_engineering_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 8, 1),
    'email': ['de-alerts@company.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=2),
    'execution_timeout': timedelta(minutes=30)
}


def audit_quality_and_dlq_check(**kwargs):
    """
    Data Quality Audit Assertion Step
    Fails the DAG pipeline if corrupt rejection threshold exceeds SLA limits (>5%).
    """
    import os
    import csv
    
    control_file = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), "data", "lakehouse", "pipeline_control.csv")
    if not os.path.exists(control_file):
        print("Pipeline control audit file missing.")
        return
    
    with open(control_file, "r", encoding="utf-8") as f:
        reader = list(csv.DictReader(f))
        if not reader:
            return
        latest = reader[-1]
        raw_cnt = int(latest.get("raw_count", 0))
        rej_cnt = int(latest.get("rejected_count", 0))
        
        rej_rate = (rej_cnt / raw_cnt * 100) if raw_cnt > 0 else 0
        print(f"Data Quality Audit Check: Raw={raw_cnt}, Rejected={rej_cnt}, Rejection Rate={rej_rate:.2f}%")
        
        if rej_rate > 5.0:
            raise ValueError(f"SLA Data Quality Violation: Rejection rate ({rej_rate:.2f}%) exceeds 5.0% SLA threshold!")


with DAG(
    dag_id='ecommerce_end_to_end_pipeline',
    default_args=default_args,
    description='Production E-Commerce Data Pipeline Orchestrator (Spark + S3 + Snowflake + dbt)',
    schedule_interval='@daily',
    catchup=False,
    tags=['production', 'spark', 'dbt', 'ecommerce', 'medallion']
) as dag:

    start_pipeline = DummyOperator(task_id='start_pipeline')

    generate_events = BashOperator(
        task_id='generate_synthetic_events',
        bash_command='python data_generator/generate_dataset.py'
    )

    spark_bronze_to_silver = BashOperator(
        task_id='spark_bronze_to_silver_transform',
        bash_command='python spark/bronze_to_silver.py'
    )

    spark_silver_to_gold = BashOperator(
        task_id='spark_silver_to_gold_aggregations',
        bash_command='python spark/silver_to_gold.py'
    )

    spark_dlq_remediation = BashOperator(
        task_id='spark_dlq_remediation_recovery',
        bash_command='python spark/dlq_reprocessor.py'
    )

    spark_fraud_detection = BashOperator(
        task_id='spark_anomaly_and_fraud_detector',
        bash_command='python spark/anomaly_fraud_detector.py'
    )

    data_quality_gates = BashOperator(
        task_id='data_quality_circuit_breaker_gates',
        bash_command='python spark/data_quality_gates.py'
    )

    dbt_run = BashOperator(
        task_id='dbt_transform_models',
        bash_command='cd dbt && dbt run --profiles-dir .'
    )

    dbt_test = BashOperator(
        task_id='dbt_data_quality_tests',
        bash_command='cd dbt && dbt test --profiles-dir .'
    )

    dlq_quality_check = PythonOperator(
        task_id='verify_data_quality_sla',
        python_callable=audit_quality_and_dlq_check
    )

    end_pipeline = DummyOperator(task_id='end_pipeline')

    # DAG Task Dependency Lineage Flow
    start_pipeline >> generate_events >> spark_bronze_to_silver
    spark_bronze_to_silver >> [spark_silver_to_gold, spark_dlq_remediation, spark_fraud_detection]
    [spark_silver_to_gold, spark_dlq_remediation, spark_fraud_detection] >> data_quality_gates
    data_quality_gates >> dbt_run >> dbt_test >> dlq_quality_check >> end_pipeline
