{{ config(materialized='incremental', unique_key='link_order_customer_key') }}

select *
from (
select
    link_order_customer_key,
    hub_order_key,
    hub_customer_key,
    min(load_dttm) load_dttm,
    min(record_source) record_source
from {{ ref('stg_raw_orders') }}
where is_valid_record = true
  and load_error_flag = false
group by
    link_order_customer_key,
    hub_order_key,
    hub_customer_key
) s
	
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} t
    where t.link_order_customer_key = s.link_order_customer_key
)
{% endif %}