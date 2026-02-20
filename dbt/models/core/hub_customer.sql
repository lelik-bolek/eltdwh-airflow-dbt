{{ config(materialized='incremental', unique_key='hub_customer_key') }}

select *
from (
select
    hub_customer_key,
    normalized_customer_id as customer_id,
    min(load_dttm) as load_dttm,
    min(record_source) as record_source
from {{ ref('stg_raw_orders') }}
where is_valid_record = true
  and load_error_flag = false
group by
    hub_customer_key,
    normalized_customer_id
) s	
	
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} t
    where t.hub_customer_key = s.hub_customer_key
)
{% endif %}