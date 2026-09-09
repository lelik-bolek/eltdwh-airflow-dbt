#!/usr/bin/env bash
# ============================================================
# setup.sh — Кроссплатформенный скрипт инициализации dbt (macOS / Linux)
# ============================================================
set -euo pipefail

echo "=== Создание виртуального окружения .venv ==="
python3 -m venv .venv

echo "=== Активация окружения ==="
# shellcheck disable=SC1091
source .venv/bin/activate

echo "=== Установка dbt-postgres (подтянет dbt-core) ==="
python -m pip install --upgrade pip
python -m pip install dbt-postgres==1.9.1

echo "=== Проверка установленной версии dbt ==="
python -m dbt --version

echo ""
echo "=== Готово! Окружение .venv настроено. ==="
echo "Активируйте его вручную: source .venv/bin/activate"