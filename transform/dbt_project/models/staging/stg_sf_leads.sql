{{ config(enabled=env_var('LAKEHOUSE_SALESFORCE', 'off') | lower in ['on', '1', 'true']) }}
-- Current sf_leads without direct identifiers (names, emails, phones stay in silver).
select
    sf_id,
    status,
    lead_source
from {{ source('silver', 'sf_leads') }}
where is_current and not is_deleted
