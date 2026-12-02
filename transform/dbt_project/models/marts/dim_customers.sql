-- Analyst-facing customer dimension: PII-minimized by design.
-- Direct identifiers (name, email, phone, address) never leave silver;
-- analysts get segmentation attributes plus a stable surrogate for joins.
-- This mirrors the Unity Catalog grant model where the analysts group has
-- no SELECT on silver (see governance/unity_catalog).
select
    c.customer_id,
    c.segment,
    c.loyalty_tier,
    cast(c.created_at as date) as customer_since,
    count(distinct s.subscription_id) as active_subscriptions,
    coalesce(sum(s.store_credit), 0) as total_store_credit
from {{ ref('stg_customers') }} c
left join {{ ref('stg_subscriptions') }} s
    on s.customer_id = c.customer_id and s.status = 'active'
group by all
