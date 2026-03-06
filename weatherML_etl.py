from airflow import DAG
from airflow.models import Variable
from airflow.decorators import task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

from datetime import datetime, timedelta
import requests

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
}

def return_snowflake_conn(con_id):
        hook = SnowflakeHook(snowflake_conn_id=con_id)
        conn = hook.get_conn()
        return conn.cursor()


@task
def train(cur, train_input_table, train_view, forecast_function_name):
    
    create_view_sql = f"""CREATE OR REPLACE VIEW {train_view} AS SELECT
        DATE as ds, TEMP_MAX, CITY
        FROM {train_input_table};"""

    
    create_model_sql = f"""CREATE OR REPLACE SNOWFLAKE.ML.FORECAST {forecast_function_name} (
        INPUT_DATA => SYSTEM$REFERENCE('VIEW', '{train_view}'),
        SERIES_COLNAME => 'CITY',
        TIMESTAMP_COLNAME => 'ds',
        TARGET_COLNAME => 'TEMP_MAX',
        CONFIG_OBJECT => {{ 'ON_ERROR': 'SKIP' }}
    );"""

    try:
        cur.execute(create_view_sql)
        cur.execute(create_model_sql)
        print(f"Model {forecast_function_name} created successfully with view {train_view}.")
    except Exception as e:
        print(e)
        raise


@task
def predict(cur, forecast_function_name, train_input_table, forecast_table, final_table):
    """
     - Generate predictions and store the results to a table named forecast_table.
     - Union your predictions with your historical data, then create the final table
    """
    make_prediction_sql = f"""BEGIN
        CALL {forecast_function_name}!FORECAST(
            FORECASTING_PERIODS => 7,
            -- Here we set your prediction interval.
            CONFIG_OBJECT => {{'prediction_interval': 0.95}}
        );
        LET x := SQLID;
        CREATE OR REPLACE TABLE {forecast_table} AS SELECT * FROM TABLE(RESULT_SCAN(:x));
    END;"""
    create_final_table_sql = f"""CREATE OR REPLACE TABLE {final_table} AS
        SELECT CITY, DATE, TEMP_MAX as actual, NULL AS forecast, NULL AS lower_bound, NULL AS upper_bound
        FROM {train_input_table}
        UNION ALL
        SELECT replace(series, '"', '') as CITY, ts as DATE, NULL AS actual, forecast, lower_bound, upper_bound
        FROM {forecast_table};"""

    try:
        cur.execute(make_prediction_sql)
        cur.execute(create_final_table_sql)
    except Exception as e:
        print(e)
        raise


with DAG(
    dag_id = 'TrainPredict',
    start_date = datetime(2026,3,4),
    catchup=False,
    tags=['ML', 'ELT'],
    schedule = '30 2 * * *'
) as dag:

    train_input_table = "raw.weather_data_lab1"
    train_view = "adhoc.city_weather_view_lab1"
    forecast_table = "adhoc._forecast_model_lab1"
    forecast_function_name = "analytics.predict_weather_model_lab1"
    final_table = "analytics.city_weather_final"
    cur = return_snowflake_conn("snowflake_con")

    train_task = train(cur, train_input_table, train_view, forecast_function_name)
    predict_task = predict(cur, forecast_function_name, train_input_table, forecast_table, final_table)
    train_task >> predict_task