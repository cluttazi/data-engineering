-- Current state of each return request. Erased (deleted) requests drop
-- out here; their history remains in the silver source for audit.
select
    return_id,
    customer_id,
    reason,
    amount,
    item_count,
    status,
    fraud_score,
    submitted_at,
    updated_at
from {{ source('silver', 'return_requests') }}
where is_current and not is_deleted
