select
    order_id,
    subscription_id,
    amount,
    currency,
    order_type,
    ship_to_city,
    channel,
    status,
    ordered_at,
    cast(ordered_at as date) as ordered_date
from {{ source('silver', 'orders') }}
