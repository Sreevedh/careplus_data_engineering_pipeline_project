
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
