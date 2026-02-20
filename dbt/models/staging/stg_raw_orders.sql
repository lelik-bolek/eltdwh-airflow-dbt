{{ config(materialized='incremental') }}

WITH NormalizeFields AS ( 
	SELECT 
	trim(lower(order_id)) normalized_order_id, -- ключи проверяются на null и '' при загрузке
	trim(lower(customer_id)) normalized_customer_id,
	trim(lower(product_id)) normalized_product_id,
	trim(lower(source_file)) normalized_source_file,
	to_char(order_date,'YYYY-MM-DD HH24:MI:SS') normalized_order_date,
	nullif(trim(lower(country)), '') normalized_country,
	nullif(trim(lower(city)), '') normalized_city,
	nullif(trim(lower(customer_name)), '') normalized_customer_name,
	nullif(trim(lower(customer_email)), '') normalized_customer_email,
	nullif(trim(lower(product_name)), '') normalized_product_name,
	nullif(trim(lower(product_category)), '') normalized_product_category,
	unit_price,
	quantity,
	load_error_flag,
	load_dttm,
	load_dag_run_id
	FROM {{ source('staging','raw_orders') }}
) 
SELECT 
	case
	  when normalized_order_id is not null
	   and normalized_customer_id is not null
	   and normalized_product_id is not null
	   and normalized_source_file is not null
	  then true
	  else false
	end as is_valid_record,
	case
	  when quantity is not null
	  then true
	  else false
	end as is_quantity_valid,
	md5(normalized_order_id) as hub_order_key,
    md5(normalized_customer_id) as hub_customer_key,
    md5(normalized_product_id) as hub_product_key,
    md5(normalized_source_file) as hub_source_key,
    -- LINK
    md5(normalized_order_id || '|' || normalized_customer_id) as link_order_customer_key,
    md5(normalized_order_id || '|' || normalized_product_id) as link_order_product_key,
    md5(normalized_order_id || '|' || normalized_source_file) as link_order_source_key,
	-- SAT
    md5(coalesce(normalized_order_date::text,'') || '|' || coalesce(normalized_country,'') || '|' || coalesce(normalized_city,'')) as order_hashdiff,
    md5(coalesce(normalized_customer_name,'') || '|' || coalesce(normalized_customer_email,'')) as customer_hashdiff,
    md5(coalesce(normalized_product_name,'') || '|' || coalesce(normalized_product_category,'')) as product_hashdiff,
    md5(coalesce(quantity::text,'') || '|' || coalesce(unit_price::text,'')) as order_product_hashdiff,
    md5(coalesce(load_dttm::text,'') || '|' || coalesce(load_dag_run_id,'') || '|' || coalesce(load_error_flag::text,'')) as source_load_hashdiff,
	normalized_source_file as record_source,
	load_dttm,
	normalized_order_id,
	normalized_order_date,
	normalized_customer_id,
	normalized_customer_name,
	normalized_customer_email,
	normalized_product_id,
	normalized_product_name,
	normalized_product_category,
	unit_price,
	quantity,
	normalized_country,
	normalized_city,
	load_error_flag,
	load_dag_run_id
FROM NormalizeFields
	{% if is_incremental() %}
    where load_dttm > (
        select max(load_dttm) from {{ this }}
    )
{% endif %}