# Run Instructions

## Запуск Airflow

Из корня проекта:

```bash
docker-compose -f docker/docker-compose.yaml up -d
```

Остановка:

```bash
docker-compose -f docker/docker-compose.yaml down
```

---

## Airflow UI

```
http://localhost:8080
```

Логин:

```
admin / admin
```

---

# Работа с dbt

## Активация окружения (Windows PowerShell)

```powershell
.\env\Scripts\Activate.ps1
```

---

## Важно

В проекте используются два профиля:

* airflow
* local_dev (для ручного запуска)

При локальном запуске необходимо использовать:

```
--target local_dev
```

---

## Запуск моделей

```bash
dbt run --select stg_raw_orders --target local_dev
```

```bash
dbt run --select core --target local_dev
```

```bash
dbt run --select marts --target local_dev
```

```bash
dbt run --select fact_order --target local_dev
```
---

# Генерация и просмотр документации

```bash
dbt docs generate --target local_dev

dbt docs serve --target local_dev
```
---

# Очистка схем

## Режим просмотра (без удаления)

```bash
dbt run-operation clean_schema_tables --args '{schema_name: staging, dry_run: true}' --target local_dev
```

```bash
dbt run-operation clean_schema_tables --args '{schema_name: core, dry_run: true}' --target local_dev
```

```bash
dbt run-operation clean_schema_tables --args '{schema_name: marts, dry_run: true}' --target local_dev
```

---

## Реальная очистка

Данные будут удалены.

```bash
dbt run-operation clean_schema_tables --args '{schema_name: staging, dry_run: false}' --target local_dev
```

```bash
dbt run-operation clean_schema_tables --args '{schema_name: core, dry_run: false}' --target local_dev
```

```bash
dbt run-operation clean_schema_tables --args '{schema_name: marts, dry_run: false}' --target local_dev
```

---

## Минимальный сценарий демонстрации

1. Запустить Docker.
2. Зайти в Airflow UI.
3. Поместить XLSX в landing.
4. Запустить первый DAG.
5. Дождаться завершения всей цепочки.
6. Проверить данные в marts.
