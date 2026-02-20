{{ config(materialized='incremental') }}

select
	nextval('marts.dim_order_sk_seq') as order_sk,
	ho.hub_order_key,
	order_id,
	order_date,
	country,
	city
FROM {{ ref('hub_order') }} ho
join {{ ref('sat_order') }} so on ho.hub_order_key = so.hub_order_key
{% if is_incremental() %}
  WHERE NOT EXISTS (
      SELECT 1
      FROM {{ this }} t
      WHERE t.order_id = ho.order_id
        AND t.order_date = so.order_date
        AND t.country = so.country
  )
{% endif %}