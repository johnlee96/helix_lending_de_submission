with loans as (
    select * from {{ ref('stg_loans') }}
),

payments as (
    select * from {{ ref('stg_payments') }}
)

select
    l.loan_id,
    l.customer_id,
    l.product_type,
    l.principal_amount,
    l.interest_rate,
    l.term_months,
    l.origination_date,
    l.origination_channel,
    l.status,
    l.borrower_info,
    p.payment_id,
    p.amount as payment_amount,
    p.timestamp as payment_timestamp,
    p.payment_method,
    p.metadata as payment_metadata
from loans as l
left join payments as p
    on l.loan_id = p.loan_id
