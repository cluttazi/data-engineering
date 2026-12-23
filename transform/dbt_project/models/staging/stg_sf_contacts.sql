{{ config(enabled=env_var('LAKEHOUSE_SALESFORCE', 'off') | lower in ['on', '1', 'true']) }}
-- Current sf_contacts without direct identifiers (names, emails, phones stay in silver).
select
    sf_id,
    account_id
from {{ source('silver', 'sf_contacts') }}
where is_current and not is_deleted
