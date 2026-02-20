{{ config(
materialized='incremental',
unique_key=['hub_source_key', 'hashdiff']
) }}

select *
from (
select
    hub_source_key,
    min(load_dttm) load_dttm,
	min(load_dag_run_id) load_dag_run_id,
	load_error_flag,
    min(record_source) record_source,
    source_load_hashdiff as hashdiff
from {{ ref('stg_raw_orders') }}
where is_valid_record = true
--   and load_error_flag = false -- это технический satellite. Он обязан хранить и ошибки тоже.
group by 
	hub_source_key,
	load_error_flag,
	source_load_hashdiff
) s
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} t
    where t.hub_source_key = s.hub_source_key
      and t.hashdiff = s.hashdiff
)
{% endif %}