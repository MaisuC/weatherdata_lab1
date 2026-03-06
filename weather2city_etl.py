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
def extract(latitude, longitude):
    """Get the past 60 days of weather for a given pair of coordinates"""

    url = "https://api.open-meteo.com/v1/forecast"

    params = {
        "latitude": latitude,
        "longitude": longitude,
        "past_days": 60,
        "forecast_days": 0,
        "daily": [
            "temperature_2m_max",
            "temperature_2m_min",
            "precipitation_sum",
            "weather_code"
        ],
        "timezone": "America/Los_Angeles"
    }

    response = requests.get(url, params=params)

    if response.status_code != 200:
        raise RuntimeError(f"API request failed: {response.status_code}")

    return response.json()



@task
def transform(raw_data, latitude, longitude, city):
    if "daily" not in raw_data:
        raise ValueError("Missing 'daily' key in API response")

    data = raw_data["daily"]

    records = []

    for i in range(len(data["time"])):
        records.append({
            "latitude": latitude,
            "longitude": longitude,
            "date": data["time"][i],
            "temp_max": data["temperature_2m_max"][i],
            "temp_min": data["temperature_2m_min"][i],
            "precipitation": data["precipitation_sum"][i],
            "weather_code": data["weather_code"][i],
            "city":city
        })

    return records


@task
def merge_records(records_per_city: list[list[dict]]) -> list[dict]:
    merged = []
    for recs in records_per_city:
        merged.extend(recs)
    return merged


@task
def load(con, target_table,records):
    try:
        con.execute("BEGIN;")

        con.execute(f"""CREATE TABLE IF NOT EXISTS {target_table} (
          latitude       FLOAT,
          longitude      FLOAT,
          date           DATE,
          temp_max       FLOAT,
          temp_min       FLOAT,
          precipitation  FLOAT,
          weather_code   VARCHAR(3),
          city           VARCHAR(100),

          PRIMARY KEY (latitude, longitude, date, city)
          )""")

        con.execute(f"""DELETE FROM {target_table}""")

    # load records
        insert_sql = f"""INSERT INTO {target_table} (latitude, longitude, date, temp_max, temp_min, precipitation, weather_code, city)
                      VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"""
        
        data = [
            (
                record["latitude"],
                record["longitude"],
                record["date"],
                record["temp_max"],
                record["temp_min"],
                record["precipitation"],
                record["weather_code"],
                record["city"]
            )
            for record in records
        ]

        con.executemany(insert_sql, data)


        con.execute("COMMIT;")
        print(f"Inserted {len(records)} records into {target_table}")

    except Exception as e:
      con.execute("ROLLBACK;")
      print(e)
      raise 

with DAG(
    dag_id='weatherData_2city_etl',
    default_args=default_args,
    start_date=datetime(2026, 3, 4),
    catchup=False,
    tags=['ETL'],
    schedule = '30 4 * * *'
) as dag:
    city1 = Variable.get("City1")
    city2 = Variable.get("City2")

    lat1 = float(Variable.get("latitude1"))
    lat2 = float(Variable.get("latitude2"))

    lon1 = float(Variable.get("longitude1"))
    lon2 = float(Variable.get("longitude2"))


    target_table = "raw.weather_data_lab1"
    cur = return_snowflake_conn("snowflake_con")

    raw1 = extract(lat1, lon1)
    rec1 = transform(raw1, lat1, lon1, city1)


    raw2 = extract(lat2, lon2)
    rec2 = transform(raw2, lat2, lon2, city2)

    
    all_records = merge_records([rec1, rec2])
    load(cur, target_table, all_records)
