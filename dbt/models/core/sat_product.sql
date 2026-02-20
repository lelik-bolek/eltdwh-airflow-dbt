{{ config(
materialized='incremental',
unique_key=['hub_product_key', 'hashdiff']
) }}

select *
from (
select
    hub_product_key,
    min(normalized_product_name) as product_name,
    min(normalized_product_category) as product_category,
    min(load_dttm) load_dttm,
    min(record_source) record_source,
    product_hashdiff as hashdiff
from {{ ref('stg_raw_orders') }}
where is_valid_record = true
  and load_error_flag = false
group by
	hub_product_key,
	product_hashdiff
) s
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} t
    where t.hub_product_key = s.hub_product_key
      and t.hashdiff = s.hashdiff
)
{% endif %}