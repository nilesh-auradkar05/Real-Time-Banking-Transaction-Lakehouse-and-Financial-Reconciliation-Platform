-- Grain: one business date. Account-day balance checks from fact_account_balance_daily:
-- closing = previous closing + net, within 0.02 (docs/data_model.md, reconciliation rules).
select
    business_date::date as business_date,
    {{ date_key('business_date') }}::number(38,0) as date_key,
    count(*)::number(38,0) as account_days,
    count_if(reconciliation_status = 'RECONCILED')::number(38,0) as reconciled_account_days,
    count_if(reconciliation_status = 'VARIANCE')::number(38,0) as variance_account_days,
    count_if(reconciliation_status = 'AMBIGUOUS_CLOSING')::number(38,0) as ambiguous_account_days,
    count_if(reconciliation_status = 'NO_COMPARABLE_PREVIOUS_DAY')::number(38,0) as no_baseline_account_days,
    -- Over the days that could be checked (a comparable previous day and a single closing).
    round(100.0 * count_if(reconciliation_status = 'RECONCILED')
          / nullif(count_if(reconciliation_status in ('RECONCILED', 'VARIANCE')), 0), 2)::number(9,2)
        as reconciled_pct,
    sum(case when reconciliation_status = 'VARIANCE' then abs(balance_variance) else 0 end)::number(18,2)
        as total_absolute_variance,
    sum(net_amount)::number(18,2) as net_cash_movement
from {{ ref('fact_account_balance_daily') }}
group by 1, 2
