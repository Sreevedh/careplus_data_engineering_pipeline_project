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
