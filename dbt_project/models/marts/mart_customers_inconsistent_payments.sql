with loan_payment_rollup as (
    select
        loan_id,
        customer_id,
        lower(product_type) as product_type,
        principal_amount,
        interest_rate,
        term_months,
        origination_date,
        lower(status) as loan_status,
        count(payment_id) as payment_events,
        coalesce(sum(payment_amount), 0) as actual_paid_to_date,
        max(payment_timestamp) as last_payment_timestamp
    from {{ ref('int_loans_payments_joined') }}
    group by 1, 2, 3, 4, 5, 6, 7, 8
),

expected_schedule as (
    select
        *,
        greatest(
            0,
            least(
                term_months,
                date_diff('month', origination_date, current_date)
            )
        ) as elapsed_months,
        case
            when term_months <= 0 or principal_amount is null then null
            when interest_rate is null then principal_amount / term_months
            when interest_rate = 0 then principal_amount / term_months
            else (
                principal_amount
                * ((interest_rate / 100.0) / 12.0)
                * pow(1 + ((interest_rate / 100.0) / 12.0), term_months)
            )
            / (pow(1 + ((interest_rate / 100.0) / 12.0), term_months) - 1)
        end as expected_monthly_payment
    from loan_payment_rollup
),

loan_metrics as (
    select
        *,
        expected_monthly_payment * elapsed_months as expected_paid_to_date
    from expected_schedule
),

reason_rows as (
    select
        customer_id,
        loan_id,
        actual_paid_to_date,
        expected_paid_to_date,
        'no_payments_after_2_months' as inconsistency_reason
    from loan_metrics
    where elapsed_months >= 2 and payment_events = 0

    union all

    select
        customer_id,
        loan_id,
        actual_paid_to_date,
        expected_paid_to_date,
        'severely_underpaid_vs_schedule' as inconsistency_reason
    from loan_metrics
    where
        expected_monthly_payment is not null
        and elapsed_months >= 3
        and actual_paid_to_date
            < (expected_monthly_payment * elapsed_months * 0.5)

    union all

    select
        customer_id,
        loan_id,
        actual_paid_to_date,
        expected_paid_to_date,
        'paid_over_120pct_principal' as inconsistency_reason
    from loan_metrics
    where
        principal_amount is not null
        and actual_paid_to_date > principal_amount * 1.20

    union all

    select
        customer_id,
        loan_id,
        actual_paid_to_date,
        expected_paid_to_date,
        'stale_payments_for_active_loan' as inconsistency_reason
    from loan_metrics
    where
        payment_events > 0
        and coalesce(last_payment_timestamp, cast(origination_date as timestamp))
            < (current_timestamp - interval '90 day')
        and loan_status not in ('paid_off', 'defaulted')
)

select
    customer_id,
    count(distinct loan_id) as inconsistent_loan_count,
    sum(actual_paid_to_date) as total_actual_paid_to_date,
    sum(expected_paid_to_date) as total_expected_paid_to_date,
    string_agg(distinct inconsistency_reason, ', ') as inconsistency_reasons
from reason_rows
group by 1
order by 2 desc, 1
