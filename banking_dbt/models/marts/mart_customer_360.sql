-- Grain: one current client. Balances and loan risk are as of the data's as-of date (the latest
-- posted business date). segment and risk_band are derived here and change between runs, so
-- snapshots/snap_customer_segment keeps their history.
with as_of as (
    select max(business_date) as as_of_date from {{ ref('fact_transaction') }} where not is_deleted
), current_clients as (
    select * from {{ ref('dim_client') }} where is_current and not is_deleted
), tx as (
    select dc.client_id, count(*) as transaction_count,
           sum(t.amount) as lifetime_net_cash_movement,
           max(t.business_date) as last_transaction_date
    from {{ ref('fact_transaction') }} t
    join {{ ref('dim_client') }} dc on dc.client_key = t.owner_client_key
    where not t.is_deleted
    group by 1
), owned_accounts as (
    select c.client_id, a.account_id
    from {{ ref('bridge_account_client') }} b
    join {{ ref('dim_client') }} c on c.client_key = b.client_key
    join {{ ref('dim_account') }} a on a.account_key = b.account_key
    where b.disposition_type = 'OWNER'
), latest_balance as (
    select account_id, closing_balance
    from {{ ref('fct_account_balance_monthly') }}
    qualify row_number() over (partition by account_id order by month_start desc) = 1
), balances as (
    select o.client_id, count(*) as owned_account_count, sum(b.closing_balance) as total_balance
    from owned_accounts o
    left join latest_balance b on b.account_id = o.account_id
    group by 1
), loan_latest as (
    select loan_id, owner_client_key, loan_amount, payments_behind, current_is_problem
    from {{ ref('mart_loan_portfolio_monthly') }}
    qualify row_number() over (partition by loan_id order by month_start desc) = 1
), loans as (
    select dc.client_id, count(*) as loan_count, sum(l.loan_amount) as original_loan_exposure,
           max(iff(l.current_is_problem, 1, 0)) = 1 as has_problem_loan,
           max(l.payments_behind) as max_payments_behind
    from loan_latest l
    join {{ ref('dim_client') }} dc on dc.client_key = l.owner_client_key
    group by 1
), assembled as (
    select c.client_key, c.client_id, c.home_district_id, c.home_region, c.gender, a.as_of_date,
           coalesce(b.owned_account_count, 0) as owned_account_count,
           b.total_balance,
           coalesce(t.transaction_count, 0) as transaction_count,
           coalesce(t.lifetime_net_cash_movement, 0) as lifetime_net_cash_movement,
           t.last_transaction_date,
           datediff('day', t.last_transaction_date, a.as_of_date) as days_since_last_transaction,
           coalesce(l.loan_count, 0) as loan_count,
           coalesce(l.original_loan_exposure, 0) as original_loan_exposure,
           coalesce(l.has_problem_loan, false) as has_problem_loan,
           coalesce(l.max_payments_behind, 0) as max_payments_behind
    from current_clients c
    cross join as_of a
    left join balances b on b.client_id = c.client_id
    left join tx t on t.client_id = c.client_id
    left join loans l on l.client_id = c.client_id
)
select
    client_key::number(38,0) as client_key,
    client_id::number(38,0) as client_id,
    home_district_id::number(38,0) as home_district_id,
    home_region::varchar as home_region,
    gender::varchar as gender,
    as_of_date::date as as_of_date,
    owned_account_count::number(38,0) as owned_account_count,
    total_balance::number(18,2) as total_balance,
    transaction_count::number(38,0) as transaction_count,
    lifetime_net_cash_movement::number(18,2) as lifetime_net_cash_movement,
    last_transaction_date::date as last_transaction_date,
    days_since_last_transaction::number(38,0) as days_since_last_transaction,
    loan_count::number(38,0) as loan_count,
    original_loan_exposure::number(18,2) as original_loan_exposure,
    has_problem_loan::boolean as has_problem_loan,
    max_payments_behind::number(38,0) as max_payments_behind,
    (case
        when owned_account_count = 0 then 'DISPONENT_ONLY'
        when last_transaction_date is null
          or days_since_last_transaction > {{ var('segment_inactive_days', 180) }} then 'INACTIVE'
        when total_balance >= {{ var('segment_premium_balance', 10000) }} then 'PREMIUM'
        when total_balance >= {{ var('segment_standard_balance', 2500) }} then 'STANDARD'
        else 'BASIC'
     end)::varchar as segment,
    (case
        when loan_count = 0 then 'NO_LOAN'
        when has_problem_loan then 'HIGH'
        when max_payments_behind >= {{ var('risk_payments_behind_medium', 2) }} then 'MEDIUM'
        else 'LOW'
     end)::varchar as risk_band
from assembled
