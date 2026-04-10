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
