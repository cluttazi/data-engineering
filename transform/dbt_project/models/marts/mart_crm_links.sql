{{ config(enabled=env_var('LAKEHOUSE_SALESFORCE', 'off') | lower in ['on', '1', 'true']) }}
-- Does each CRM record's external id resolve to a live commerce record?
-- matched: it does; orphan: an id is set but nothing has it; unlinked: no id.
with accounts as (
    select
        'account' as record_type,
        a.sf_id,
        a.customer_id as external_id,
        c.customer_id is not null as resolves
    from {{ ref('stg_sf_accounts') }} as a
    left join {{ ref('stg_customers') }} as c on a.customer_id = c.customer_id
),

opportunities as (
    select
        'opportunity' as record_type,
        o.sf_id,
        o.subscription_id as external_id,
        s.subscription_id is not null as resolves
    from {{ ref('stg_sf_opportunities') }} as o
    left join {{ ref('stg_subscriptions') }} as s on o.subscription_id = s.subscription_id
),

links as (
    select * from accounts
    union all
    select * from opportunities
)

select
    record_type,
    sf_id,
    external_id,
    case
        when external_id is null then 'unlinked'
        when resolves then 'matched'
        else 'orphan'
    end as link_status
from links
