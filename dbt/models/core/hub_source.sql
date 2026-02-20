{{ config(materialized='incremental', unique_key='hub_source_key') }}

select *
from (
select
    hub_source_key,
    record_source as source_file,
    min(load_dttm) as load_dttm,
    min(record_source) as record_source
from {{ ref('stg_raw_orders') }}
where is_valid_record = true
  and load_error_flag = false
group by
    hub_source_key,
    record_source
) s
	
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} t
    where t.hub_source_key = s.hub_source_key
)
{% endif %}