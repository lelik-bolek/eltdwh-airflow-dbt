{# 
  ================================================
  Макрос: clean_schema_tables.sql
  Назначение: Очищает все таблицы в указанной схеме 
              (DELETE FROM) без удаления самих таблиц
  Поддерживаемые БД: PostgreSQL
  Расположение: dbt/macros/clean_schema_tables.sql
  ================================================
#}

{% macro clean_schema_tables(schema_name, dry_run=True) %}
  
  {# 
    -- ПАРАМЕТРЫ МАКРОСА:
    -- schema_name: имя схемы, которую нужно очистить (обязательный)
    -- dry_run:     если True - только показать SQL команды без выполнения
    --              если False - реально выполнить DELETE операции
    #}
  
  {# Логируем начало работы макроса #}
  {% do log('🔍 Начинаем очистку схемы: ' ~ schema_name, info=True) %}
  {% if dry_run %}
    {% do log('⚠️  РЕЖИМ ПРОСМОТРА (dry_run = True) - удаление не выполняется', info=True) %}
  {% else %}
    {% do log('⚡ РЕЖИМ ВЫПОЛНЕНИЯ (dry_run = False) - данные будут удалены!', info=True) %}
  {% endif %}

  {# 
    -- ШАГ 1: Получаем список ВСЕХ таблиц в указанной схеме
    -- Используем information_schema.tables для PostgreSQL
    -- Фильтруем только обычные таблицы (BASE TABLE), исключаем вьюхи
  #}
  {% set get_tables_query %}
    SELECT 
      table_name
    FROM 
      information_schema.tables
    WHERE 
      table_schema = '{{ schema_name | lower }}'  -- PostgreSQL хранит имена в нижнем регистре
      AND table_type = 'BASE TABLE'                -- Только таблицы, не представления
    ORDER BY 
      table_name;                                 -- Для читаемости вывода
  {% endset %}

  {# 
    -- ШАГ 2: Выполняем запрос и получаем список таблиц
    -- execute проверяет, что мы не в стадии парсинга
  #}
  {% if execute %}
    {% set results = run_query(get_tables_query) %}
    {% set table_list = results.columns[0].values() %}
  {% else %}
    {% set table_list = [] %}
  {% endif %}

  {# 
    -- ШАГ 3: Проверяем, есть ли таблицы для очистки
  #}
  {% if table_list | length == 0 %}
    {% do log('❌ В схеме ' ~ schema_name ~ ' не найдено таблиц для очистки', info=True) %}
  {% else %}
    {% do log('✅ Найдено таблиц для очистки: ' ~ table_list | length, info=True) %}
    {% do log('📋 Список таблиц: ' ~ table_list | join(', '), info=True) %}
    {% do log('---', info=True) %}

    {# 
      -- ШАГ 4: Проходим по каждой таблице и формируем DELETE команды
      -- Используем TRUNCATE? Нет, DELETE FROM для сохранения структуры и возможности отката
      -- Используем обычный DELETE без условий, чтобы удалить все строки
    #}
    {% for table_name in table_list %}
      
      {# Формируем полное имя таблицы с указанием схемы #}
      {% set full_table_name = schema_name ~ '.' ~ table_name %}
      
      {# 
        -- Формируем SQL команду для очистки таблицы
        -- PostgreSQL: DELETE FROM schema.table;
        -- Команда быстро выполняется и логируется стандартными средствами
      #}
      {% set delete_sql = "DELETE FROM " ~ full_table_name ~ ";" %}
      
      {# 
        -- ШАГ 5: Выводим команду в лог (всегда, даже в dry_run)
        -- Добавляем порядковый номер для удобства
      #}
      {% do log("  " ~ loop.index ~ ". " ~ delete_sql, info=True) %}
      
      {# 
        -- ШАГ 6: Если не режим просмотра - ВЫПОЛНЯЕМ команду
        -- Важно: реальное удаление произойдет только при dry_run=False
      #}
      {% if not dry_run %}
        {% do run_query(delete_sql) %}
        {% do log('     ✅ Выполнено', info=True) %}
      {% else %}
        {% do log('     📝 Пропущено (dry_run)', info=True) %}
      {% endif %}
      
    {% endfor %}
    
    {% do log('---', info=True) %}
    
    {# 
      -- ШАГ 7: Итоговый отчет
    #}
    {% if not dry_run %}
      {% do log('✅ Очистка схемы ' ~ schema_name ~ ' успешно завершена!', info=True) %}
      {% do log('   Удалено строк: ' ~ table_list | length ~ ' таблиц очищены', info=True) %}
    {% else %}
      {% do log('📋 Режим просмотра завершен. Для реальной очистки выполните с dry_run=False', info=True) %}
    {% endif %}
    
  {% endif %}

{% endmacro %}