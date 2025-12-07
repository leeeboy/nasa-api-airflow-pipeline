from airflow import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import json


## define the DAG
with DAG(
    dag_id = 'nasa_apod_postgres',
    start_date = datetime.today() - timedelta(days=1),
    schedule = '@daily',
    catchup = False
)as dag:
    
    ##step 1: create the table if it doesnot exist
    
    @task
    def create_table():
        ## initialize the postgres hook to create the table
        postgres_hook = PostgresHook(postgres_conn_id="postgres_default")

        ##sql query
        create_table_query = """
        CREATE TABLE IF NOT EXISTS apod_data(
    id SERIAL PRIMARY KEY,
    title VARCHAR(255),
    explanation TEXT,
    url TEXT,
    date DATE,
    media_type VARCHAR(50)
    );

"""

        ## execute the query using postgres hook
        postgres_hook.run(create_table_query)

    ##step 2: extract the NASA API Data(APOD - Astronomy Picture of the Day) - Extract 

    extract_apod = HttpOperator(
        task_id = 'extract_apod',
        http_conn_id='nasa_api',  ##connection id defined in airflow for nasa api
        endpoint = 'planetary/apod?api_key={{conn.nasa_api.password}}',    ## nasa api endpoint for apid    
        method = 'GET',
        response_filter = lambda response:response.json(), ##convert api response to json
    )
    ##step 3: tranform the data

    @task 
    def transform_apod_data(response):
        apod_data = {
            'title': response.get('title',''),
            'explanation' : response.get('explanation', ''),
            'url' : response.get('url',''),
            'date': response.get('date',''),
            'media_type' : response.get('media_type','')
        }
        return apod_data

    ##step 4: load the data into postgres SQL

    @task
    def load_data_to_postgres(apod_data):

        ## initialise the postgreshook
        postgres_hook = PostgresHook(postgres_conn_id="postgres_default")


        ## define the SQL Insert query
        insert_query = """
        INSERT INTO apod_data (title, explanation, url, date, media_type)
        VALUES (%s,%s,%s,%s,%s);
        """

        ##execute the SQL query
        postgres_hook.run(insert_query, parameters=(
        apod_data['title'],
        apod_data['explanation'],
        apod_data['url'],
        apod_data['date'],
        apod_data['media_type']
        ))


    ##step 5: verify the data ingestion using DBViewer


    ##step 6: define the task dependencies
    create_table() >> extract_apod ##Transfer
 
    transformed_data = transform_apod_data(extract_apod.output) ##Extract
    load_data_to_postgres(transformed_data) ##Load
