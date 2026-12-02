-- Order fact at native grain, JPY-normalized via the FX batch feed.
select
    o.order_id,
    o.subscription_id,
    s.customer_id,
    o.ordered_date,
    o.ordered_at,
    o.order_type,
    o.channel,
    o.status,
    o.currency,
    o.amount,
    case
        when o.currency = 'JPY' then o.amount
        else round(o.amount / nullif(fx.rate, 0), 2)
    end as amount_jpy
from {{ ref('stg_orders') }} o
left join {{ ref('stg_subscriptions') }} s on s.subscription_id = o.subscription_id
left join {{ ref('stg_fx_rates') }} fx
    on fx.quote_currency = o.currency and fx.base_currency = 'JPY'
