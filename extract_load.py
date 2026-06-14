import requests
import pandas as pd
from sqlalchemy import create_engine

# 1. Настройки подключения к базе данных (которую мы подняли в Docker)
DB_USER = 'airflow'
DB_PASSWORD = 'airflow'
DB_HOST = 'localhost' # Подключаемся с твоего компьютера к порту, проброшенному из Docker
DB_PORT = '5432'
DB_NAME = 'airflow'

# Формируем строку подключения для SQLAlchemy (библиотека для удобной работы с БД)
engine = create_engine(f'postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}')

def extract_data():
    """Извлекаем данные (Extract) из Rick and Morty API"""
    print("Начинаем скачивать данные...")
    url = "https://rickandmortyapi.com/api/character"
    
    # Делаем GET запрос к API
    response = requests.get(url)
    response.raise_for_status() # Проверяем, что запрос прошел без ошибок (статус 200 OK)
    
    # API возвращает JSON, в котором есть блок 'info' и 'results'.
    # Нас интересует список персонажей, который лежит в 'results'.
    data = response.json()
    characters = data['results']
    
    # Кладем данные в Pandas DataFrame (это по сути удобная таблица)
    df = pd.DataFrame(characters)
    
    # Некоторые колонки в API (origin, location, episode) содержат вложенные списки и словари.
    # Так как мы делаем "сырой" слой (Raw Data), просто превратим их в строки,
    # чтобы база данных Postgres не ругалась на сложные типы.
    df['origin'] = df['origin'].astype(str)
    df['location'] = df['location'].astype(str)
    df['episode'] = df['episode'].astype(str)
    
    print(f"Скачано персонажей: {len(df)} (забрали пока только первую страницу для простоты).")
    return df

def load_data(df):
    """Загружаем данные (Load) в PostgreSQL"""
    print("Сохраняем данные в базу...")
    
    # Сохраняем датафрейм в таблицу raw_characters.
    # if_exists='replace' означает, что если таблица уже есть, мы её перезапишем (идеально для тестов).
    # index=False означает, что мы не будем сохранять номера строк (индексы Pandas) в базу.
    df.to_sql('raw_characters', engine, if_exists='replace', index=False)
    
    print("Данные успешно загружены в таблицу raw_characters!")

if __name__ == "__main__":
    # Запускаем наш мини-пайплайн
    raw_df = extract_data()
    load_data(raw_df)
