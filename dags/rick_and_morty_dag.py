from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
from sqlalchemy import create_engine, text

DB_USER = 'airflow'
DB_PASSWORD = 'airflow'
DB_HOST = 'postgres'
DB_PORT = '5432'
DB_NAME = 'airflow'

engine = create_engine(f'postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}')

def extract_and_load():
    """Шаг 1: Извлекаем и загружаем (Extract & Load) сырые данные"""
    print("Начинаем скачивать данные...")
    url = "https://rickandmortyapi.com/api/character"
    response = requests.get(url)
    response.raise_for_status()
    
    data = response.json()
    characters = data['results']
    
    df = pd.DataFrame(characters)
    df['origin'] = df['origin'].astype(str)
    df['location'] = df['location'].astype(str)
    df['episode'] = df['episode'].astype(str)
    
    df.to_sql('raw_characters', engine, if_exists='replace', index=False)
    print(f"Скачано {len(df)} персонажей. Данные сохранены в raw_characters!")

def transform_data():
    """Шаг 2: Трансформируем (Transform) данные с помощью чистого SQL"""
    print("Начинаем трансформацию данных...")
    
    # Наш SQL-запрос: создаем витрину, очищаем ее и заливаем красивые данные
    sql_query = """
    -- 1. Создаем финальную таблицу-витрину (Data Mart)
    CREATE TABLE IF NOT EXISTS mart_characters (
        id INTEGER PRIMARY KEY,
        name VARCHAR(255),
        status VARCHAR(50),
        species VARCHAR(100),
        gender VARCHAR(50),
        origin_name VARCHAR(255)
    );

    -- 2. Полностью очищаем таблицу перед заливкой (Full Refresh),
    -- чтобы не было задвоений при ежедневном запуске
    TRUNCATE TABLE mart_characters;

    -- 3. Выбираем сырые данные, очищаем и кладем в витрину
    INSERT INTO mart_characters (id, name, status, species, gender, origin_name)
    SELECT DISTINCT -- Убираем дубликаты
        CAST(id AS INTEGER),
        name,
        status,
        species,
        gender,
        -- Крутой трюк: вытаскиваем название планеты из строки с помощью регулярного выражения
        SUBSTRING(origin FROM '''name'': ''([^'']+)''') AS origin_name
    FROM raw_characters
    WHERE 
        id IS NOT NULL 
        AND status = 'Alive'; -- Оставляем только живых персонажей
    """
    
    # Выполняем SQL в базе данных
    with engine.begin() as conn:
        conn.execute(text(sql_query))
        
    print("Трансформация завершена. Витрина mart_characters готова!")


default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='rick_and_morty_etl',
    default_args=default_args,
    start_date=datetime(2023, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['pet_project'],
) as dag:

    # Задача 1 (Extract & Load)
    task_extract_load = PythonOperator(
        task_id='extract_and_load_api_data',
        python_callable=extract_and_load,
    )

    # Задача 2 (Transform) - наша новая задача
    task_transform = PythonOperator(
        task_id='transform_and_create_mart',
        python_callable=transform_data,
    )

    # Устанавливаем порядок: сначала скачиваем, ПОТОМ трансформируем
    task_extract_load >> task_transform
