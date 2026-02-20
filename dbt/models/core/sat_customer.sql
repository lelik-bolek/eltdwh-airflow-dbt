{{ config(
materialized='incremental',
unique_key=['hub_customer_key', 'hashdiff']
) }}

select *
from (
select
    hub_customer_key,
    min(normalized_customer_name) as customer_name,
    min(normalized_customer_email) as customer_email,
    min(load_dttm) load_dttm,
    min(record_source) record_source,
    customer_hashdiff as hashdiff
from {{ ref('stg_raw_orders') }}
where is_valid_record = true
  and load_error_flag = false
group by
	hub_customer_key,
	customer_hashdiff
) s
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} t
    where t.hub_customer_key = s.hub_customer_key
      and t.hashdiff = s.hashdiff
)
{% endif %}