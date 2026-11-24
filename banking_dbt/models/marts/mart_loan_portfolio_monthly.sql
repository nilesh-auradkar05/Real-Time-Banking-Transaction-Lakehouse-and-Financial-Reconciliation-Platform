-- Grain: one loan per calendar month, from the grant month through the month of the data's
-- as-of date (latest posted business date, the same as-of fact_loan uses).
-- Repayment progress is measured from LO transactions on the business timeline.
-- Status is the CURRENT status only: SCD2 loan versions run on the pipeline clock (when the
-- replay changed them), so the source has no status history on business dates to report here.
with loans as (
    select f.source_loan_id as loan_id, f.loan_key, f.account_key, f.owner_client_key,
           f.branch_district_key, f.data_origin_key, f.loan_amount, f.duration_months,
           f.monthly_payment, l.granted_date, l.account_id
    from {{ ref('fact_loan') }} f
    join {{ ref('fin_loan') }} l on l.loan_id = f.source_loan_id
    where not f.is_deleted and l.granted_date is not null
), as_of as (
    select max(trans_date) as as_of_date from {{ ref('fin_trans') }} where not is_deleted
), bounds as (
    select date_trunc('month', min(l.granted_date))::date as first_month, max(a.as_of_date) as as_of_date
    from loans l cross join as_of a
), months as (
    select dateadd(month, seq.n, b.first_month)::date as month_start
    from bounds b
    cross join (select row_number() over (order by seq4()) - 1 as n
                from table(generator(rowcount => 1200))) seq
    where dateadd(month, seq.n, b.first_month) <= date_trunc('month', b.as_of_date)
), repayments as (
    -- One loan per account in this dataset, so repayments match on the account (as fact_loan does).
    select source_account_id as account_id, date_trunc('month', business_date)::date as month_start,
           count(*) as payments_in_month, sum(abs(amount)) as repaid_in_month
    from {{ ref('fact_transaction') }}
    where not is_deleted and category_code = 'LO' and amount < 0
    group by 1, 2
), grid as (
    select l.*, m.month_start, least(last_day(m.month_start), b.as_of_date) as snapshot_date
    from loans l
    join months m on m.month_start >= date_trunc('month', l.granted_date)
    cross join bounds b
), progress as (
    select g.*,
        coalesce(r.payments_in_month, 0) as payments_in_month,
        coalesce(r.repaid_in_month, 0) as repaid_in_month,
        sum(coalesce(r.payments_in_month, 0)) over (partition by g.loan_id order by g.month_start
            rows between unbounded preceding and current row) as payments_made_to_date,
        sum(coalesce(r.repaid_in_month, 0)) over (partition by g.loan_id order by g.month_start
            rows between unbounded preceding and current row) as repaid_to_date,
        -- Whole months since grant, capped at the term: the same approximation as fact_loan.
        least(g.duration_months, greatest(datediff('month', g.granted_date, g.snapshot_date), 0))
            as payments_expected_to_date
    from grid g
    left join repayments r on r.account_id = g.account_id and r.month_start = g.month_start
)
select
    p.loan_id::number(38,0) as loan_id,
    p.month_start::date as month_start,
    p.snapshot_date::date as snapshot_date,
    {{ date_key('p.snapshot_date') }}::number(38,0) as snapshot_date_key,
    p.loan_key::number(38,0) as loan_key,
    p.account_key::number(38,0) as account_key,
    p.owner_client_key::number(38,0) as owner_client_key,
    p.branch_district_key::number(38,0) as branch_district_key,
    coalesce(d.region, 'UNKNOWN')::varchar as branch_region,
    coalesce(o.origin_code, 'unknown')::varchar as data_origin,
    p.granted_date::date as granted_date,
    p.loan_amount::number(18,2) as loan_amount,
    p.duration_months::number(38,0) as duration_months,
    p.monthly_payment::number(18,2) as monthly_payment,
    p.payments_in_month::number(38,0) as payments_in_month,
    p.repaid_in_month::number(18,2) as repaid_in_month,
    p.payments_made_to_date::number(38,0) as payments_made_to_date,
    p.payments_expected_to_date::number(38,0) as payments_expected_to_date,
    greatest(p.payments_expected_to_date - p.payments_made_to_date, 0)::number(38,0) as payments_behind,
    p.repaid_to_date::number(18,2) as repaid_to_date,
    greatest(p.loan_amount - p.repaid_to_date, 0)::number(18,2) as amount_outstanding,
    (p.payments_expected_to_date - p.payments_made_to_date
        >= {{ var('risk_payments_behind_medium', 2) }})::boolean as is_in_arrears,
    coalesce(dl.status_code, 'UNKNOWN')::varchar as current_status_code,
    coalesce(dl.status_name, 'UNKNOWN')::varchar as current_status_name,
    coalesce(dl.is_problem, false)::boolean as current_is_problem
from progress p
left join {{ ref('dim_loan') }} dl on dl.loan_key = p.loan_key
left join {{ ref('dim_district') }} d on d.district_key = p.branch_district_key
left join {{ ref('dim_data_origin') }} o on o.data_origin_key = p.data_origin_key
