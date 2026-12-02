-- Order fact at native grain, JPY-normalized via the FX batch feed.
-- stg_fx_rates holds one row per currency *per business date*; join only the
-- latest quote per currency so a multi-day feed cannot fan orders out (same
-- rule as the gold job).
with latest_fx as (
    select quote_currency, rate
    from {{ ref('stg_fx_rates') }}
    where base_currency = 'JPY'
    qualify row_number() over (partition by quote_currency order by business_date desc) = 1
)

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
left join latest_fx fx on fx.quote_currency = o.currency
