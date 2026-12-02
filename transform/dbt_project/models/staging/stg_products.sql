-- Product catalog reference data, one row per product code (latest ingest
-- wins if the feed is re-sent).
select
    product_code,
    name as product_name,
    category,
    unit_price,
    active,
    cast(business_date as date) as business_date
from {{ source('silver', 'products') }}
qualify row_number() over (partition by product_code order by _ingest_ts desc) = 1
