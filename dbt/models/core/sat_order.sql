{{ config(
materialized='incremental',
unique_key=['hub_order_key', 'hashdiff']
) }}

select *
from (
select
    hub_order_key,
    min(normalized_order_date) as order_date,
    min(normalized_country) as country,
    min(normalized_city) as city,
    min(load_dttm) load_dttm,
    min(record_source) record_source,
    order_hashdiff as hashdiff
from {{ ref('stg_raw_orders') }}
where is_valid_record = true
  and load_error_flag = false
group by 
  hub_order_key,
  order_hashdiff
) s
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} t
    where t.hub_order_key = s.hub_order_key
      and t.hashdiff = s.hashdiff
)
{% endif %}