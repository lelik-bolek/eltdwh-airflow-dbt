@echo off
REM ============================================================
REM setup.bat — Скрипт инициализации dbt (Windows)
REM ============================================================
setlocal enabledelayedexpansion

echo === Создание виртуального окружения .venv ===
python -m venv .venv
if %ERRORLEVEL% neq 0 (
    echo [ОШИБКА] Не удалось создать виртуальное окружение.
    exit /b 1
)

echo === Активация окружения ===
call .venv\Scripts\activate.bat
if %ERRORLEVEL% neq 0 (
    echo [ОШИБКА] Не удалось активировать виртуальное окружение.
    exit /b 1
)

echo === Установка dbt-postgres (подтянет dbt-core) ===
python -m pip install --upgrade pip
python -m pip install dbt-postgres==1.9.1
if %ERRORLEVEL% neq 0 (
    echo [ОШИБКА] Не удалось установить dbt-postgres.
    exit /b 1
)

echo === Проверка установленной версии dbt ===
python -m dbt --version

echo.
echo === Готово! Окружение .venv настроено. ===
echo Активируйте его вручную: .venv\Scripts\activate.bat

endlocal