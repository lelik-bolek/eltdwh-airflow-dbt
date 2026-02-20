{{ config(
    materialized='incremental'
) }}

-- Step 1: расширяем sat_order_product, подтягиваем hub_key
with s as (
        select distinct on (lop.link_order_product_key)
        lop.link_order_product_key,
        lop_link.hub_order_key,
        lop_link.hub_product_key,
        ho.order_id,
        loc_link.hub_customer_key,
        lop.quantity,
        lop.unit_price,
        lop.load_dttm
    from core.sat_order_product lop
    join core.link_order_product lop_link
      on lop.link_order_product_key = lop_link.link_order_product_key
    join core.hub_order ho
      on lop_link.hub_order_key = ho.hub_order_key
    join core.link_order_customer loc_link
      on ho.hub_order_key = loc_link.hub_order_key
)

-- Step 2: строим факт с surrogate_key из измерений
select
    nextval('marts.fact_order_sk_seq') as fact_order_sk,
    s.link_order_product_key,
    o.order_sk,
    c.customer_sk,
    p.product_sk,
    s.quantity,
    s.unit_price,
    s.quantity * s.unit_price as total_amount,
    o.order_date
from s
join {{ ref('dim_order') }} o
    on s.hub_order_key = o.hub_order_key
join {{ ref('dim_customer') }} c
    on s.hub_customer_key = c.hub_customer_key and c.current_flag = true
join {{ ref('dim_product') }} p
    on s.hub_product_key = p.hub_product_key and p.current_flag = true

{% if is_incremental() %}
-- инкрементальная вставка: проверяем комбинацию surrogate_key
where not exists (
    select 1
    from {{ this }} t
    where t.order_sk = o.order_sk
      and t.customer_sk = c.customer_sk
      and t.product_sk = p.product_sk
)
{% endif %}