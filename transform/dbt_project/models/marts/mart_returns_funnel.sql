-- Return request funnel by reason: where requests sit and how they
-- resolve. Note: erased requests (data-minimization deletes) are absent
-- by design; the funnel reflects live state, the silver history retains audit.
with returns as (
    select
        reason,
        status,
        amount,
        fraud_score
    from {{ ref('stg_return_requests') }}
)

select
    reason,
    count(*) as requests,
    count(*) filter (status = 'submitted') as submitted,
    count(*) filter (status = 'under_review') as under_review,
    count(*) filter (status = 'approved') as approved,
    count(*) filter (status = 'rejected') as rejected,
    round(
        count(*) filter (status = 'approved')
        / nullif(count(*) filter (status in ('approved', 'rejected')), 0),
        3
    ) as approval_rate,
    round(avg(amount), 2) as avg_amount,
    round(avg(fraud_score), 0) as avg_fraud_score
from returns
group by reason
order by requests desc
