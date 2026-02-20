

# Используем новую версию Airflow 2.9
FROM apache/airflow:2.9.2

# Устанавливаем git внутри контейнера
USER root
RUN apt-get update && apt-get install -y git && apt-get clean
USER airflow

# Работаем от пользователя airflow
USER airflow

# Копируем файл с зависимостями (dbt и дополнительные пакеты)
COPY docker/requirements.txt /requirements.txt

# Устанавливаем зависимости внутри контейнера
RUN pip install --no-cache-dir -r /requirements.txt

# Опционально: рабочая директория для dbt внутри контейнера
WORKDIR /opt/airflow/dbt
