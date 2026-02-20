{{ config(
    materialized='incremental',
    unique_key=['hub_product_key','product_name','effective_from']

) }}

WITH base AS (
	SELECT
		hub_product_key,
		product_name,
		product_category,
		load_dttm AS effective_from,
        	lead(load_dttm) over (
    			partition by hub_product_key
    			order by load_dttm, product_name
		) + interval '1 sec' AS effective_to

	FROM {{ ref('sat_product') }} 
),
effective AS (
		SELECT
			hub_product_key,
			product_name,
			product_category,
			effective_from,
			effective_to,
			CASE
			WHEN effective_to IS NULL THEN true
			ELSE false
			END AS current_flag
		FROM base
)
SELECT
	nextval('marts.dim_product_sk_seq') as product_sk,
	hp.hub_product_key,
	hp.product_id,
	e.product_name,
	e.product_category,
	e.effective_from,
	e.effective_to,
	e.current_flag
FROM {{ ref('hub_product') }} hp
JOIN effective e ON hp.hub_product_key = e.hub_product_key
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} t
    where t.hub_product_key = hp.hub_product_key
      and t.effective_from = e.effective_from
)
{% endif %}