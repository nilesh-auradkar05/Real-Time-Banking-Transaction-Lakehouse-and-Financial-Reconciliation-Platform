-- Grain: one account per calendar month, from the account's first active month through the
-- month of the data's as-of date (the latest business date with a posted transaction).
-- Periodic snapshot fact: a month without activity carries the last known closing balance
-- forward, so closing_balance is additive across accounts on one date and never summed over time.
-- snapshot_date is the month end, or the as-of date for the current (partial) month.
with daily as (
    select account_id, account_key, owner_client_key, branch_district_key, data_origin_key,
           business_date, date_trunc('month', business_date)::date as month_start,
           transaction_count, credit_amount, debit_amount, net_amount,
           opening_balance, closing_balance, reconciliation_status
    from {{ ref('fact_account_balance_daily') }}
), as_of as (
    select max(business_date) as as_of_date, min(month_start) as first_month from daily
), months as (
    select dateadd(month, seq.n, a.first_month)::date as month_start
    from as_of a
    cross join (select row_number() over (order by seq4()) - 1 as n
                from table(generator(rowcount => 1200))) seq
    where dateadd(month, seq.n, a.first_month) <= date_trunc('month', a.as_of_date)
), spans as (
    select account_id, min(month_start) as first_month from daily group by 1
), activity as (
    select account_id, month_start,
           sum(transaction_count) as transaction_count,
           sum(credit_amount) as credit_amount,
           sum(debit_amount) as debit_amount,
           sum(net_amount) as net_amount,
           count_if(reconciliation_status = 'RECONCILED') as reconciled_days,
           count_if(reconciliation_status = 'VARIANCE') as variance_days,
           count_if(reconciliation_status = 'AMBIGUOUS_CLOSING') as ambiguous_days,
           -- Dimension keys of the version in force on the month's last active day.
           max_by(account_key, business_date) as account_key,
           max_by(owner_client_key, business_date) as owner_client_key,
           max_by(branch_district_key, business_date) as branch_district_key,
           min(data_origin_key) as data_origin_key
    from daily group by 1, 2
), first_opening as (
    select account_id, opening_balance
    from daily
    qualify row_number() over (partition by account_id order by business_date) = 1
), month_close as (
    -- Last day in the month whose closing balance could be determined (not AMBIGUOUS_CLOSING).
    select account_id, month_start, business_date as closing_date, closing_balance
    from daily
    where closing_balance is not null
    qualify row_number() over (partition by account_id, month_start order by business_date desc) = 1
), grid as (
    select s.account_id, m.month_start
    from spans s join months m on m.month_start >= s.first_month
), filled as (
    select
        g.account_id, g.month_start,
        least(last_day(g.month_start), ao.as_of_date) as snapshot_date,
        a.account_id is not null as has_activity,
        mc.closing_balance is null as closing_carried_forward,
        last_value(a.account_key) ignore nulls over (partition by g.account_id order by g.month_start
            rows between unbounded preceding and current row) as account_key,
        last_value(a.owner_client_key) ignore nulls over (partition by g.account_id order by g.month_start
            rows between unbounded preceding and current row) as owner_client_key,
        last_value(a.branch_district_key) ignore nulls over (partition by g.account_id order by g.month_start
            rows between unbounded preceding and current row) as branch_district_key,
        last_value(a.data_origin_key) ignore nulls over (partition by g.account_id order by g.month_start
            rows between unbounded preceding and current row) as data_origin_key,
        coalesce(a.transaction_count, 0) as transaction_count,
        coalesce(a.credit_amount, 0) as credit_amount,
        coalesce(a.debit_amount, 0) as debit_amount,
        coalesce(a.net_amount, 0) as net_amount,
        coalesce(a.reconciled_days, 0) as reconciled_days,
        coalesce(a.variance_days, 0) as variance_days,
        coalesce(a.ambiguous_days, 0) as ambiguous_days,
        last_value(mc.closing_balance) ignore nulls over (partition by g.account_id order by g.month_start
            rows between unbounded preceding and current row) as closing_balance,
        last_value(mc.closing_date) ignore nulls over (partition by g.account_id order by g.month_start
            rows between unbounded preceding and current row) as closing_balance_date
    from grid g
    cross join as_of ao
    left join activity a on a.account_id = g.account_id and a.month_start = g.month_start
    left join month_close mc on mc.account_id = g.account_id and mc.month_start = g.month_start
), with_opening as (
    select f.*,
        coalesce(lag(f.closing_balance) over (partition by f.account_id order by f.month_start),
                 fo.opening_balance) as opening_balance
    from filled f
    left join first_opening fo on fo.account_id = f.account_id
)
select
    w.account_id::number(38,0) as account_id,
    w.month_start::date as month_start,
    w.snapshot_date::date as snapshot_date,
    {{ date_key('w.snapshot_date') }}::number(38,0) as snapshot_date_key,
    w.account_key::number(38,0) as account_key,
    w.owner_client_key::number(38,0) as owner_client_key,
    w.branch_district_key::number(38,0) as branch_district_key,
    coalesce(d.region, 'UNKNOWN')::varchar as branch_region,
    w.data_origin_key::number(38,0) as data_origin_key,
    coalesce(o.origin_code, 'unknown')::varchar as data_origin,
    w.has_activity::boolean as has_activity,
    w.transaction_count::number(38,0) as transaction_count,
    w.credit_amount::number(18,2) as credit_amount,
    w.debit_amount::number(18,2) as debit_amount,
    w.net_amount::number(18,2) as net_amount,
    w.opening_balance::number(18,2) as opening_balance,
    w.closing_balance::number(18,2) as closing_balance,
    w.closing_balance_date::date as closing_balance_date,
    (w.closing_carried_forward and w.closing_balance is not null)::boolean as closing_carried_forward,
    w.reconciled_days::number(38,0) as reconciled_days,
    w.variance_days::number(38,0) as variance_days,
    w.ambiguous_days::number(38,0) as ambiguous_days
from with_opening w
left join {{ ref('dim_district') }} d on d.district_key = w.branch_district_key
left join {{ ref('dim_data_origin') }} o on o.data_origin_key = w.data_origin_key
