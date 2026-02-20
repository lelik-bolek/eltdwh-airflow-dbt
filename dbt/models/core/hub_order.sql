{{ config(materialized='incremental', unique_key='hub_order_key') }}

select *
from (
select
    hub_order_key,
    normalized_order_id as order_id,
    min(load_dttm) as load_dttm,
    min(record_source) as record_source
from {{ ref('stg_raw_orders') }}
where is_valid_record = true
  and load_error_flag = false
group by
    hub_order_key,
    normalized_order_id
) s	
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} t
    where t.hub_order_key = s.hub_order_key
)
{% endif %}