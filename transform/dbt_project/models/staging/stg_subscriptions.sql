select
    subscription_id,
    customer_id,
    plan,
    currency,
    store_credit,
    status,
    started_at,
    updated_at
from {{ source('silver', 'subscriptions') }}
where is_current and not is_deleted
