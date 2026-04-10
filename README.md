# 🏥 CarePlus Data Pipeline — AWS End-to-End Architecture

> An end-to-end cloud data pipeline built on AWS that ingests raw `.csv` and `.log` files from a healthcare support system, transforms them through automated Lambda functions and AWS Glue jobs, stores them in a Redshift data warehouse, and visualises insights in Power BI.

---

## 📐 Architecture Overview

![Pipeline Architecture](./aws_project_pipeline.svg)

The pipeline is split into two parallel tracks based on the nature of the source data:

| Track | Source | Destination | Analytics Layer |
|---|---|---|---|
| **Support Logs** | `.log` files (unstructured) | S3 → Parquet → Redshift | Power BI |
| **Support Tickets** | `.csv` files (structured) | S3 → Glue → Parquet → Redshift | Power BI|

---

## 🗂️ S3 Bucket Structure

**Bucket name:** `careplus-db-project-sree`

```
careplus-db-project-sree/
├── support-logs/
│   ├── raw/          ← Raw .log files ingested from source
│   └── processed/    ← Transformed Parquet files (Lambda output)
│
└── support-tickets/
    ├── raw/          ← Raw .csv files ingested from source
    └── processed/    ← Transformed Parquet files (Glue + Lambda output)
```

---

## 🔄 Pipeline Walkthrough

### Step 1 — Create the S3 Bucket and Folder Structure

Create the S3 bucket `careplus-db-project-sree` (or any unique name) in your AWS account, then manually create the four folders shown above using the AWS Console

---

### Step 2 — Push Local Data to S3

A Python script reads the source files from your local desktop and uploads them to the appropriate `raw/` folder in S3.
Python code for logs file
```python
import os
from dotenv import load_dotenv
from datetime import datetime, timedelta
import boto3


#---------- Configuration ---------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATE_TRACKER = os.path.join(BASE_DIR,"log_date_tracker.txt")
LOGS_FILE = os.path.join(BASE_DIR,"day-wise-logs-data/")

BUCKET = "care-plus-project-sree"
S3_PREFIX = "support-logs/raw/"


load_dotenv()

AWS_CONFIG = {
    "aws_access_key_id": os.getenv("AWS_ACCESS_KEY"),
    "aws_secret_access_key": os.getenv("SECRET_KEY"),
    "region_name": os.getenv("REGION")
}

#------- Functions -------
def fetch_last_date(file):
    if os.path.exists(file):
        with open(file, "r") as f:
            content = f.read()
    
        return content

def fetch_next_date(last_date):
    date = datetime.strptime(last_date, "%Y-%m-%d")
    next_date = date + timedelta(days=1)
    next_date_str = datetime.strftime(next_date, "%Y-%m-%d")
    return next_date_str

def update_tracker_file(next_date):
    if os.path.exists(DATE_TRACKER):
        with open(DATE_TRACKER, "w") as f:
            f.write(next_date)
        return "Update Tracker updated successfully"
    
def upload_to_aws_s3(s3_file_path, BUCKET, log_file_path):
    s3_client = boto3.client("s3", **AWS_CONFIG) #connection

    with open(log_file_path, "r", encoding='utf-8') as f:
        content = f.read()

    s3_client.put_object(Bucket = BUCKET, Body = content, Key = s3_file_path)
    print(f"Data written to s3_logs - {log_file_path}")


def main_call_log_function():
    while True:
        last_date = fetch_last_date(DATE_TRACKER)
        next_date = fetch_next_date(last_date)
        print(f"Last date: {last_date} | Next date: {next_date}")

        if os.path.exists(LOGS_FILE+f"support_logs_{next_date}.log"):
            update_tracker_file(next_date)

            log_files = f"support_logs_{next_date}.log"
            log_file_path = os.path.join(LOGS_FILE, log_files)

            s3_file_path = f"{S3_PREFIX}{log_files}"

            upload_to_aws_s3(s3_file_path, BUCKET, log_file_path)
        
        else:
            print("The next date has not yet been made.")
            break

if __name__ == "__main__":
    main_call_log_function()
```

Python Code for ticket files
```python

from datetime import datetime, timedelta
import boto3
from sqlalchemy import create_engine
from io import StringIO
import time
import pandas as pd

#---------- Configuration ---------
DATE_TRACKER = "date_tracker.txt"
LOGS_FILE = "day-wise-logs-data/"

BUCKET = "care-plus-project-sree"
S3_PREFIX = "support-tickets/raw/"

import os
from dotenv import load_dotenv
load_dotenv()

AWS_CONFIG = {
    "aws_access_key_id": os.getenv("AWS_ACCESS_KEY"),
    "aws_secret_access_key": os.getenv("SECRET_KEY"),
    "region_name": os.getenv("REGION")
}

db_config = {
    "host": "localhost",
    "port": "3306",
    "user": "****",  # change
    "password": "****", # change
    "database": "careplus_support_db"
}


#------- Functions -------


def get_engine(config):
    return create_engine(f"mysql+pymysql://{config['user']}:{config['password']}@{config['host']}:{config['port']}/{config['database']}")

def fetch_last_date(file):
    if os.path.exists(file):
        with open(file, "r") as f:
            content = f.readline()
    
        return content.strip()

def fetch_next_date(last_date):
    print(f"Last date fetched from tracker - {last_date}")
    date = datetime.strptime(last_date, "%Y-%m-%d")
    next_date = date + timedelta(days=1)
    print(f"Next date to be ingested - {next_date}")
    next_date_str = datetime.strftime(next_date, "%Y-%m-%d")
    return next_date_str

def update_tracker_file(next_date):
    if os.path.exists(DATE_TRACKER):
        with open(DATE_TRACKER, "w") as f:
            f.write(next_date)
        return "Update Tracker updated successfully"
    
def upload_to_aws_s3(s3_file_path, BUCKET, df):
    s3_client = boto3.client("s3", **AWS_CONFIG) #connection

    csv_buffer = StringIO()
    df.to_csv(csv_buffer, index=False)


    s3_client.put_object(Bucket = BUCKET, Body = csv_buffer.getvalue(), Key = s3_file_path)
    time.sleep(180) # to ensure file is uploaded before we move forward
    print(f"Data written to s3 - {s3_file_path}")



def main_call_ticket_function():
    while True:
        last_date = fetch_last_date(DATE_TRACKER)
        next_date = fetch_next_date(last_date)
        print(next_date)
        engine = get_engine(db_config)

        query = f"""
                SELECT * FROM support_tickets
                WHERE DATE(created_at) = '{next_date}';
                """
        df = pd.read_sql(query, engine)

        if df.empty:
            print("The next date has not yet been made.")
            break
        
        else:
            update_tracker_file(next_date)
            log_files = f"support_logs_{next_date}.csv"
            s3_file_path = f"{S3_PREFIX}{log_files}"
            upload_to_aws_s3(s3_file_path, BUCKET, df)
           

if __name__ == "__main__":
    main_call_ticket_function()

```


After this step:
- `support-logs/raw/` contains raw `.log` files
- `support-tickets/raw/` contains raw `.csv` files

---

### Step 3 — Lambda Function: Transform Support Logs

An AWS Lambda function is triggered automatically whenever a new file lands in `support-logs/raw/`. It reads the raw `.log` file, parses and transforms it, then writes the output as a **Parquet** file to `support-logs/processed/`.

**Trigger:** S3 Event Notification → `support-logs/raw/` → `PUT`

**Runtime:** Python 3.x with `pandas` and `pyarrow` (packaged as a Lambda Layer)

```python
import json
import boto3
import re
import pandas as pd
import io

def read_s3_file(bucket, key):
    s3 = boto3.client('s3')
    response = s3.get_object(Bucket=bucket, Key=key)
    content = response['Body'].read().decode('utf-8')
    return content

def write_to_s3(df, bucket, key):
    csv_buffer = io.BytesIO()
    df.to_parquet(csv_buffer, index=False)
    s3 = boto3.client('s3')
    s3.put_object(Bucket=bucket, Key=key, Body=csv_buffer.getvalue())
    return {
        'statusCode': 200,
        'body': f"Successfully inserted file into {bucket}/{key}"
    }

def log_file_processing(content):
    log_list = [log.strip() for log in content.split('---') if log]

    log_pattern = re.compile(
    r'(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) \[(?P<log_level>[A-Za-z0-9_]+)\] '
    r'(?P<component>[^\s]+) - TicketID=(?P<ticket_id>[^\s]+) SessionID=(?P<session_id>[^\s]+)\s*'
    r'IP=(?P<ip>.*?) \| ResponseTime=(?P<response_time>-?\d+)ms \| CPU=(?P<cpu>[\d.]+)% \| EventType=(?P<event_type>.*?) \| Error=(?P<error>\w+)\s*'
    r'UserAgent="(?P<user_agent>.*?)"\s*'
    r'Message="(?P<message>.*?)"\s*'
    r'Debug="(?P<debug>.*?)"\s*'
    r'TraceID=(?P<trace_id>.*)'
    )

    # Extract structured data
    parsed_entries = []
    for entry in log_list:
        match = log_pattern.search(entry)
        if match:
            parsed_entries.append(match.groupdict())
    
    df = pd.DataFrame(parsed_entries)
    df.drop(columns = 'trace_id', inplace=True)
    
    b = list(df['response_time'])
    response_time = []
    for value in b:
        num = int(value.removesuffix('ms'))
        response_time.append(num)
    df['response_time'] = response_time
    
    cpu = list(df['cpu'])
    cpu_value_float = []
    for value in cpu:
        num = float(value.removesuffix('%'))
        cpu_value_float.append(num)

    df['cpu'] = cpu_value_float

    df['error'] = df['error'].str.lower().map({'true':True, 'false':False})
    df['timestamp'] = pd.to_datetime(df['timestamp'], format='%Y-%m-%d %H:%M:%S', errors='coerce')

    log_word_replace = {'INF0':'INFO', 'DEBG':'DEBUG', 'warnING':'WARNING'}
    df['log_level'] = df['log_level'].replace(log_word_replace)

    df[df.duplicated()]
    df.drop_duplicates(inplace = True)
    return df

def lambda_handler(event, context):
    record = event['Records'][0]
    bucket = record['s3']['bucket']['name']
    key = record['s3']['object']['key']

    content = read_s3_file(bucket, key)
    df = log_file_processing(content)

    output_key = 'support-logs/processed/'+ key.split('/')[2].replace('.log','.parquet')
    result = write_to_s3(df, bucket, output_key)
    print(result)
```

---

### Step 4 — AWS Glue Job: Transform Support Tickets

An AWS Glue job is used to transform the raw `.csv` support ticket files. The pipeline was first designed visually using **AWS Glue Studio** (drag-and-drop ETL canvas), then the auto-generated script was exported and refined.

The Glue job reads from `support-tickets/raw/`, applies transformations (type casting, null handling, column renaming), and writes Parquet output to `support-tickets/processed/`.

---

### Step 5 — Lambda Function: Automate the Glue Job

A second Lambda function is triggered by S3 events on `support-tickets/raw/` to automatically kick off the Glue job whenever new data arrives.

**Trigger:** S3 Event Notification → `support-tickets/raw/` → `PUT`

```python
import boto3

glue = boto3.client('glue')

def lambda_handler(event, context):
    # Get the S3 file path
    bucket = event['Records'][0]['s3']['bucket']['name']
    input_key = event['Records'][0]['s3']['object']['key']
    s3_input_path = f's3://{bucket}/{input_key}'

    print(f"Triggering Glue job with file: {s3_input_path}")

    response = glue.start_job_run(
        JobName='automate_etl_support_tickets',  
        Arguments={
            '--input_file_path': s3_input_path
        }
    )
```

---

### Step 6 — Ad-Hoc Queries with AWS Athena

AWS Athena is connected to both `support-logs/processed/` and `support-tickets/processed/` via the **AWS Glue Data Catalog**. This allows analysts to run ad-hoc SQL queries directly on the Parquet files in S3 without moving data.

**Setup:**
1. Run an AWS Glue Crawler on both `processed/` paths to auto-generate table schemas in the Glue Data Catalog.
2. Open Athena and select the `careplus` database.
3. Query directly:

```sql
-- Example: Find high-priority unresolved tickets
SELECT ticket_id, created_at, priority, status
FROM support_tickets_processed
WHERE priority = 'HIGH'
  AND status != 'RESOLVED'
ORDER BY created_at DESC;
```

---

### Step 7 — Load to Amazon Redshift (Data Warehouse)

Both processed folders are loaded into **Amazon Redshift** as the central data warehouse layer. A Lambda function automates the COPY command into Redshift whenever new Parquet files land in `processed/`.

**Trigger:** S3 Event Notification → `support-logs/processed/` OR `support-tickets/processed/` → `PUT`

Python code for logs

```python
import psycopg2
import json

REDSHIFT_SERVER = 'REDSHIFT_SERVER'
REDSHIFT_USER = 'REDSHIFT_USER'
REDSHIFT_PASSWORD = 'REDSHIFT_PASSWORD'
DATABASE_NAME = 'DATABASE_NAME'
IAM_ROLE = 'IAM_ROLE'
PORT = '5439'
S3_KEY = 's3://care-plus-project-sree/support-logs/processed/'
REDSHIFT_TABLE = 'public.support_logs'




def lambda_handler(event, context):
    conn = psycopg2.connect(
        dbname= DATABASE_NAME, 
        user= REDSHIFT_USER,
        password= REDSHIFT_PASSWORD,
        host= REDSHIFT_SERVER,
        port= PORT
    )
    # print(conn)
    cur = conn.cursor()

    sql_query = f'''
        COPY {REDSHIFT_TABLE}
        FROM {S3_KEY}
        IAM_ROLE {IAM_ROLE}
        FORMAT AS PARQUET
        REGION 'eu-north-1'; 
    '''

    cur.execute(sql_query)
    conn.commit()

    cursor.close()
    conn.close()
```

Python code for tickets
```python
import json

import psycopg2
import json

REDSHIFT_SERVER = 'REDSHIFT_SERVER'
REDSHIFT_USER = 'REDSHIFT_USER'
REDSHIFT_PASSWORD = 'REDSHIFT_PASSWORD'
DATABASE_NAME = 'DATABASE_NAME'
IAM_ROLE = 'IAM_ROLE'
PORT = '5439'
S3_KEY = 's3://care-plus-project-sree/support-tickets/processed/'
REDSHIFT_TABLE = 'public.support_tickets'




def lambda_handler(event, context):
    conn = psycopg2.connect(
        dbname= DATABASE_NAME, 
        user= REDSHIFT_USER,
        password= REDSHIFT_PASSWORD,
        host= REDSHIFT_SERVER,
        port= PORT
    )
    # print(conn)
    cur = conn.cursor()

    sql_query = f'''
        COPY {REDSHIFT_TABLE}
        FROM {S3_KEY}
        IAM_ROLE {IAM_ROLE}
        FORMAT AS PARQUET
        REGION 'eu-north-1'; 
    '''

    cur.execute(sql_query)
    conn.commit()

    cursor.close()
    conn.close()
```
---

### Step 8 — Power BI Dashboard

Power BI is connected to Amazon Redshift as the data source using the **Amazon Redshift connector** (DirectQuery or Import mode).

- Hitting **Refresh** in Power BI pulls the latest data from Redshift into the dashboard.
- All new data that has flowed through the pipeline (source → S3 raw → processed → Redshift) is automatically reflected in the visuals.

**Connection details (Power BI Desktop):**

```
Connector : Amazon Redshift
Server    : your-cluster.xxxx.us-east-1.redshift.amazonaws.com:5439
Database  : careplus_db
```

---

## 🛠️ Tech Stack

| Layer | Service / Tool |
|---|---|
| Source Data | Local `.csv` & `.log` files |
| Object Storage | Amazon S3 |
| Ingestion | Python + boto3 |
| Log Transformation | AWS Lambda (Python) |
| Ticket Transformation | AWS Glue (PySpark) |
| Automation | AWS Lambda (S3 triggers) |
| Ad-Hoc Analytics | AWS Athena |
| Data Warehouse | Amazon Redshift |
| BI & Dashboards | Microsoft Power BI |

---

## ⚙️ IAM Permissions Required

This is just an general overview of the Access required

| Principal | Permissions Needed |
|---|---|
| Lambda Execution Role | `AmazonS3FullAccess` |
| Glue Job Role | `AWSGlueServiceRole` |
| Redshift Role | `AmazonRedshiftAllCommandsFullAccess` (for COPY command) |

---

## 📁 Repository Structure

```
careplus-pipeline/
├── README.md
├── assets/
│   └── pipeline-architecture.png
├── ingestion/
│   └── upload_to_s3.py
├── lambda/
│   ├── transform_logs/
│   │   └── lambda_function.py
│   ├── trigger_glue/
│   │   └── lambda_function.py
│   └── load_to_redshift/
│       └── lambda_function.py
└── glue/
    └── support_tickets_etl.py
```

---
*Built with ❤️ on AWS | CarePlus Support Analytics Platform*
