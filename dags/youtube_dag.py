from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import subprocess
import os


# Get the directory where this DAG file is located
DAG_FOLDER = os.path.dirname(os.path.abspath(__file__))

# Scripts are in the same folder as the DAG
FETCH_SCRIPT_PATH = os.path.join(DAG_FOLDER, 'fetch_youtube_data.py')
LOAD_SCRIPT_PATH = os.path.join(DAG_FOLDER, 'load_data_to_mongo.py')

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 10, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    'is459_assignment_youtube',
    default_args=default_args,
    description='YouTube data ETL pipeline',
    schedule=None,  # Manual trigger only
    catchup=False,
)

# Task 1: Fetch YouTube data
def run_fetch_youtube_data():
    """Execute the fetch_youtube_data.py script"""
    result = subprocess.run(['python', FETCH_SCRIPT_PATH], capture_output=True, text=True)
    print(result.stdout)
    if result.returncode != 0:
        raise Exception(f"Script failed: {result.stderr}")

fetch_task = PythonOperator(
    task_id='fetch_youtube_data',
    python_callable=run_fetch_youtube_data,
    dag=dag,
)

# Task 2: Load data to MongoDB
def run_load_data_to_mongo():
    """Execute the load_data_to_mongo.py script"""
    result = subprocess.run(['python', LOAD_SCRIPT_PATH], capture_output=True, text=True)
    print(result.stdout)
    if result.returncode != 0:
        raise Exception(f"Script failed: {result.stderr}")

load_task = PythonOperator(
    task_id='load_data_to_mongo',
    python_callable=run_load_data_to_mongo,
    dag=dag,
)

# Set task dependencies
fetch_task >> load_task  # fetch_task runs first, then load_task
