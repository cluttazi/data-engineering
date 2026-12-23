{{ config(enabled=env_var('LAKEHOUSE_SALESFORCE', 'off') | lower in ['on', '1', 'true']) }}
-- Current sf_opportunities without direct identifiers (names, emails, phones stay in silver).
select
    sf_id,
    account_id,
    stage_name,
    amount,
    close_date,
    subscription_id
from {{ source('silver', 'sf_opportunities') }}
where is_current and not is_deleted
