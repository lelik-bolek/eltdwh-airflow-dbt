# Runbook: Инструкция по эксплуатации и отладке ELT DWH

Документ описывает регламент развёртывания, локального запуска, генерации документации, очистки схем и устранения сбоев в проекте `eltdwh-airflow-dbt`.

---

## 1. Развёртывание и инициализация (Docker)

### Шаг 1.1. Настройка переменных окружения
Создайте файл `docker/.env` со следующими параметрами:
```bash
PROJECT_ROOT=/абсолютный/путь/к/eltdwh-airflow-dbt
DB_USER=postgres
DB_PASSWORD=postgres
DB_NAME=dwh
AIRFLOW_USERNAME=admin
AIRFLOW_PASSWORD=admin
DBT_PROFILES_DIR=/абсолютный/путь/к/eltdwh-airflow-dbt/dbt

```

### Шаг 1.2. Запуск контейнеров

```bash
cd docker
docker compose up -d --build

```

Airflow UI доступен по адресу: `http://localhost:8080` (логин/пароль: `admin` / `admin`).

---

## 2. Локальная разработка и ручной запуск dbt

Для локальной отладки моделей без участия Airflow используется профиль `local_dev`.

### Шаг 2.1. Активация виртуального окружения

```powershell
# Windows PowerShell
.\env\Scripts\Activate.ps1

```

### Шаг 2.2. Запуск слоёв трансформации

```bash
# Проверка соединения с базой
dbt debug --target local_dev

# Слой Staging
dbt run --select stg_raw_orders --target local_dev

# Слой Core (Data Vault 2.0: Hubs, Links, Sats)
dbt run --select core --target local_dev

# Слой Marts (Star Schema: Dimensions SCD2 & Fact)
dbt run --select marts --target local_dev

```

---

## 3. Документация dbt

Генерация и просмотр каталога данных и графа происхождения моделей (Lineage):

```bash
# Генерация артефактов
dbt docs generate --target local_dev

# Запуск локального веб-сервера с документацией
dbt docs serve --target local_dev

```

---

## 4. Регламентные процедуры очистки схем

Для очистки таблиц перед повторными тестовыми прогонами используются встроенные макросы `clean_schema_tables`.

### Режим симуляции (Dry-Run, без удаления данных):

```bash
dbt run-operation clean_schema_tables --args '{schema_name: staging, dry_run: true}' --target local_dev
dbt run-operation clean_schema_tables --args '{schema_name: core, dry_run: true}' --target local_dev
dbt run-operation clean_schema_tables --args '{schema_name: marts, dry_run: true}' --target local_dev

```

### Фактическая очистка (Данные удаляются):

```bash
dbt run-operation clean_schema_tables --args '{schema_name: staging, dry_run: false}' --target local_dev
dbt run-operation clean_schema_tables --args '{schema_name: core, dry_run: false}' --target local_dev
dbt run-operation clean_schema_tables --args '{schema_name: marts, dry_run: false}' --target local_dev

```

---

## 5. Сквозной демонстрационный сценарий (End-to-End)

1. Запустить контейнеры через `docker compose up -d`.
2. Поместить входной файл заказов в директорию `data/landing/`.
3. В интерфейсе Airflow запустить первый DAG `1_precheck_xlsx_intake`.
4. Дождаться каскадного завершения всей цепочки (DAG 1 -> 6).
5. Проверить наполнение витрин в схеме `marts` (`dim_customer`, `dim_product`, `dim_order`, `fact_order`).

---

## 6. Диагностика и действия при сбоях (Troubleshooting)

- **Сбой на этапе проверки файла (DAG 1):**
- *Причина:* Повторная загрузка уже обработанного файла или некорректный формат.
- *Действие:* Проверить лог задачи `check_idempotency` в UI Airflow. Невалидные файлы изолируются во временной директории.


- **Сбой на этапе dbt моделей (DAG 4, 5 или 6):**
- *Причина:* Ошибка SQL-логики, нарушение типов данных или недоступность БД.
- *Действие:* Изучить лог упавшего таска, запустить сбойную модель локально через `dbt run --select <model_name> --target local_dev`, исправить ошибку и выполнить `Clear` упавшей задачи в Airflow UI (повторный запуск безопасен благодаря идемпотентности и инкрементальности `WHERE NOT EXISTS`).
