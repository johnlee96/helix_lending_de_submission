with loan_level as (
    select
        loan_id,
        lower(product_type) as product_type,
        lower(status) as loan_status,
        origination_date,
        max(payment_timestamp) as last_payment_timestamp,
        count(payment_id) as payment_events
    from {{ ref('int_loans_payments_joined') }}
    group by 1, 2, 3, 4
),

scored as (
    select
        loan_id,
        product_type,
        coalesce(
            date_diff(
                'day',
                cast(last_payment_timestamp as date),
                current_date
            ),
            date_diff('day', origination_date, current_date)
        ) as days_since_last_payment,
        case
            when loan_status in ('paid_off', 'defaulted') then false
            when date_diff('day', origination_date, current_date) < 30
                then false
            else true
        end as is_eligible_for_30d_delinquency,
        case
            when loan_status in ('paid_off', 'defaulted') then false
            when date_diff('day', origination_date, current_date) < 30
                then false
            when coalesce(
                date_diff(
                    'day',
                    cast(last_payment_timestamp as date),
                    current_date
                ),
                date_diff('day', origination_date, current_date)
            ) > 30 then true
            else false
        end as is_30d_delinquent
    from loan_level
)

select
    product_type,
    sum(case when is_eligible_for_30d_delinquency then 1 else 0 end)
        as eligible_loans,
    sum(case when is_30d_delinquent then 1 else 0 end)
        as delinquent_30d_loans,
    case
        when sum(
            case when is_eligible_for_30d_delinquency then 1 else 0 end
        ) = 0 then 0
        else round(
            1.0
            * sum(case when is_30d_delinquent then 1 else 0 end)
            / sum(
                case when is_eligible_for_30d_delinquency then 1 else 0 end
            ),
            4
        )
    end as delinquency_30d_rate,
    max(current_date) as as_of_date
from scored
group by 1
order by 1
