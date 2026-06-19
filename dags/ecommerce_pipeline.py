from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.gcs import GCSCreateBucketOperator
from datetime import datetime, timedelta
import requests
import json
import pandas as pd

default_args = {
    'owner': 'yutthakai',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'yutthakai_ecommerce_pipeline_v2',
    default_args=default_args,
    description='End-to-End Pipeline: สั่ง Create Bucket และแปลงข้อมูลลงเครื่องคอมพิวเตอร์',
    schedule_interval='@daily',
    catchup=False
) as dag:

    # 1. สั่ง Create (สร้าง) Bucket บน Google Cloud อัตโนมัติจากตรงนี้เลย!
    create_gcs_bucket = GCSCreateBucketOperator(
        task_id='create_gcs_bucket_automatically',
        # ระบบจะใช้ชื่อโปรเจกต์ของคุณสร้างถังชื่อนี้ให้ทันที
        bucket_name='yutthakai-ecommerce-pipeline-bucket',
        location='asia-southeast1', # สิงคโปร์ ใกล้บ้านเราสุด
        gcp_conn_id='google_cloud_default'
    )

    # 2. สเต็ปดึงข้อมูลจาก API (Extract)
    def extract_and_save():
        url = "http://host.docker.internal:8000/orders/"
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        data = response.json()
        
        file_path = "/opt/airflow/logs/raw_orders.json"
        with open(file_path, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=4)

    # 3. สเต็ปแปลงข้อมูลเป็น CSV ลงเครื่อง (Transform)
    def transform_data_local():
        raw_path = "/opt/airflow/logs/raw_orders.json"
        execution_date = datetime.now().strftime("%Y%m%d_%H%M%S")
        clean_path = f"/opt/airflow/logs/transformed_orders_{execution_date}.csv"
        
        df = pd.read_json(raw_path)
        df.columns = [col.lower() for col in df.columns]
        df['processed_at'] = datetime.now()
        df.to_csv(clean_path, index=False, encoding='utf-8-sig')

    extract_task = PythonOperator(
        task_id='extract_data_from_api',
        python_callable=extract_and_save
    )

    transform_task = PythonOperator(
        task_id='transform_json_to_csv_local',
        python_callable=transform_data_local
    )

    # จัดลำดับ: สั่งสร้างถังคลาวด์ไปพร้อมๆ กับการดึงและแปลงข้อมูลในเครื่อง
    create_gcs_bucket >> extract_task >> transform_task