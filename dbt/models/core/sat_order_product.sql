{{ config(
materialized='incremental',
unique_key=['link_order_product_key', 'hashdiff']
) }}

select *
from (
select
    link_order_product_key,
    min(quantity) quantity,
	min(unit_price) unit_price,
    min(load_dttm) load_dttm,
    min(record_source) record_source,
    order_product_hashdiff as hashdiff
from {{ ref('stg_raw_orders') }}
where is_valid_record = true
  and load_error_flag = false
	and is_quantity_valid = true
group by
	link_order_product_key,
	order_product_hashdiff
) s
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} t
    where t.link_order_product_key = s.link_order_product_key
      and t.hashdiff = s.hashdiff
)
{% endif %}