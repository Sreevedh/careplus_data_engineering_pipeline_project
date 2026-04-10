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