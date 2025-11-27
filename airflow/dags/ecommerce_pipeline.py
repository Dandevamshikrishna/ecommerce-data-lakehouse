from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import requests
import json
from minio import Minio
from io import BytesIO
import os

default_args = {
    'owner': 'data-engineer',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# Configuration
FASTAPI_URL = os.getenv('FASTAPI_URL', 'http://fastapi:8000')
MINIO_ENDPOINT = os.getenv('MINIO_ENDPOINT', 'minio:9000')
MINIO_ACCESS_KEY = os.getenv('MINIO_ACCESS_KEY', 'minioadmin')
MINIO_SECRET_KEY = os.getenv('MINIO_SECRET_KEY', 'minioadmin')

def get_minio_client():
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False
    )

def extract_full_data(**context):
    """Extract full dataset from FastAPI - Day 0 load"""
    print(f"Extracting full data from {FASTAPI_URL}/api/orders/full")
    
    response = requests.get(f"{FASTAPI_URL}/api/orders/full", params={"limit": 1000})
    response.raise_for_status()
    
    data = response.json()
    
    # Store metadata in XCom
    context['task_instance'].xcom_push(key='extraction_time', value=data['extraction_time'])
    context['task_instance'].xcom_push(key='total_records', value=data['total_records'])
    
    return data

def extract_incremental_data(**context):
    """Extract incremental data since last run"""
    # Get last extraction time from XCom or use default
    last_run = context['task_instance'].xcom_pull(
        key='extraction_time',
        task_ids='extract_full_data',
        default=datetime(2024, 1, 1).isoformat()
    )
    
    print(f"Extracting incremental data since {last_run}")
    
    response = requests.get(
        f"{FASTAPI_URL}/api/orders/incremental",
        params={"since": last_run, "limit": 100}
    )
    response.raise_for_status()
    
    data = response.json()
    
    context['task_instance'].xcom_push(key='extraction_time', value=data['extraction_time'])
    context['task_instance'].xcom_push(key='total_records', value=data['total_records'])
    
    return data

def load_to_bronze(**context):
    """Load raw data to MinIO bronze layer"""
    task_id = context['params']['extract_task_id']
    data = context['task_instance'].xcom_pull(task_ids=task_id)
    
    if not data or 'data' not in data:
        print("No data to load")
        return
    
    # Create MinIO client
    minio_client = get_minio_client()
    
    # Prepare file path
    execution_date = context['execution_date'].strftime('%Y%m%d_%H%M%S')
    load_type = data['load_type']
    file_name = f"orders_{load_type}_{execution_date}.json"
    
    # Convert to JSON bytes
    json_data = json.dumps(data).encode('utf-8')
    json_bytes = BytesIO(json_data)
    
    # Upload to MinIO
    minio_client.put_object(
        bucket_name='bronze',
        object_name=f"ecommerce/orders/{file_name}",
        data=json_bytes,
        length=len(json_data),
        content_type='application/json'
    )
    
    print(f"Loaded {data['total_records']} records to bronze/ecommerce/orders/{file_name}")
    
    # Push file path to XCom for Spark job
    context['task_instance'].xcom_push(key='bronze_file_path', value=f"ecommerce/orders/{file_name}")

with DAG(
    'ecommerce_full_load',
    default_args=default_args,
    description='Full data extraction - Day 0 load',
    schedule_interval=None,  # Manual trigger only
    catchup=False,
    tags=['ecommerce', 'full-load'],
) as dag_full:
    
    extract = PythonOperator(
        task_id='extract_full_data',
        python_callable=extract_full_data,
    )
    
    load = PythonOperator(
        task_id='load_to_bronze',
        python_callable=load_to_bronze,
        params={'extract_task_id': 'extract_full_data'}
    )
    
    spark_bronze_to_silver = BashOperator(
        task_id='transform_bronze_to_silver',
        bash_command='''
        docker exec ecommerce-data-lakehouse-spark-master-1 spark-submit \
        --master spark://spark-master:7077 \
        --packages org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.2,org.apache.hadoop:hadoop-aws:3.3.4 \
        /opt/spark/jobs/bronze_to_silver.py \
        --file_path {{ task_instance.xcom_pull(task_ids='load_to_bronze', key='bronze_file_path') }}
        '''
    )
    
    spark_silver_to_gold = BashOperator(
        task_id='transform_silver_to_gold',
        bash_command='''
        docker exec ecommerce-data-lakehouse-spark-master-1 spark-submit \
        --master spark://spark-master:7077 \
        --packages org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.2,org.apache.hadoop:hadoop-aws:3.3.4 \
        /opt/spark/jobs/silver_to_gold.py
        '''
    )
    
    extract >> load >> spark_bronze_to_silver >> spark_silver_to_gold

# DAG for Incremental Load
with DAG(
    'ecommerce_incremental_load',
    default_args=default_args,
    description='Incremental data extraction',
    schedule_interval='0 * * * *',  # Every hour
    catchup=False,
    tags=['ecommerce', 'incremental-load'],
) as dag_incremental:
    
    extract_inc = PythonOperator(
        task_id='extract_incremental_data',
        python_callable=extract_incremental_data,
    )
    
    load_inc = PythonOperator(
        task_id='load_to_bronze',
        python_callable=load_to_bronze,
        params={'extract_task_id': 'extract_incremental_data'}
    )
    
    spark_bronze_to_silver_inc = BashOperator(
        task_id='transform_bronze_to_silver',
        bash_command='''
        docker exec ecommerce-data-lakehouse-spark-master-1 spark-submit \
        --master spark://spark-master:7077 \
        --packages org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.2,org.apache.hadoop:hadoop-aws:3.3.4 \
        /opt/spark/jobs/bronze_to_silver.py \
        --file_path {{ task_instance.xcom_pull(task_ids='load_to_bronze', key='bronze_file_path') }}
        '''
    )
    
    spark_silver_to_gold_inc = BashOperator(
        task_id='transform_silver_to_gold',
        bash_command='''
        docker exec ecommerce-data-lakehouse-spark-master-1 spark-submit \
        --master spark://spark-master:7077 \
        --packages org.apache.iceberg:iceberg-spark-runtime-3.4_2.12:1.4.2,org.apache.hadoop:hadoop-aws:3.3.4 \
        /opt/spark/jobs/silver_to_gold.py
        '''
    )
    
    extract_inc >> load_inc >> spark_bronze_to_silver_inc >> spark_silver_to_gold_inc
