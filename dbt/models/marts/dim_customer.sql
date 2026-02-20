{{ config(materialized='incremental',
    unique_key=['hub_customer_key', 'effective_from']
) }}

WITH base AS (
	SELECT
		hub_customer_key,
		customer_name,
		customer_email,
		load_dttm AS effective_from,
		lead(load_dttm) over (
            		partition by hub_customer_key 
            		order by load_dttm, customer_name
        	) + interval '1 sec' AS effective_to
	FROM {{ ref('sat_customer') }}
),
effective AS (
		SELECT
			hub_customer_key,
			customer_name,
			customer_email,
			effective_from,
			effective_to,
			CASE
			WHEN effective_to IS NULL THEN true
			ELSE false
			END AS current_flag
		FROM base
)
select
	nextval('marts.dim_customer_sk_seq') as customer_sk,
	hc.hub_customer_key,
	customer_id,
	SPLIT_PART(customer_name, ' ', 1) name,
	SPLIT_PART(customer_name, ' ', 2) last_name,
	customer_email,
	effective_from,
	effective_to,
	current_flag
from {{ ref('hub_customer') }} hc
join effective e on hc.hub_customer_key = e.hub_customer_key
{% if is_incremental() %}
  WHERE NOT EXISTS (
      SELECT 1
      FROM {{ this }} t
      WHERE t.customer_id = hc.customer_id
        AND t.customer_email = e.customer_email
  )
{% endif %}