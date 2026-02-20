{{ config(materialized='incremental', unique_key='hub_product_key') }}

select *
from (
select
    hub_product_key,
    normalized_product_id as product_id,
    min(load_dttm) as load_dttm,
    min(record_source) as record_source
from {{ ref('stg_raw_orders') }}
where is_valid_record = true
  and load_error_flag = false
group by
    hub_product_key,
    normalized_product_id
) s
	
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} t
    where t.hub_product_key = s.hub_product_key
)
{% endif %}