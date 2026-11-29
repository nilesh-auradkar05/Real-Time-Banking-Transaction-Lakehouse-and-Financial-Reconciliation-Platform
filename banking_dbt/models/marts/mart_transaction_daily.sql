-- Grain: business date x data origin x transaction type (direction, type, operation, category)
-- x branch region. Amounts and counts add up across any grain column; active_accounts does not
-- (an account can appear under several types or days), so never sum it.
select
    t.business_date::date as business_date,
    {{ date_key('t.business_date') }}::number(38,0) as date_key,
    t.data_origin::varchar as data_origin,
    coalesce(tt.direction, 'UNKNOWN')::varchar as direction,
    coalesce(t.trans_type, 'UNKNOWN')::varchar as type_code,
    t.operation_code::varchar as operation_code,
    t.category_code::varchar as category_code,
    coalesce(d.region, 'UNKNOWN')::varchar as branch_region,
    count(*)::number(38,0) as transaction_count,
    count(distinct t.source_account_id)::number(38,0) as active_accounts,
    sum(case when t.amount > 0 then t.amount else 0 end)::number(18,2) as credit_amount,
    sum(case when t.amount < 0 then t.amount else 0 end)::number(18,2) as debit_amount,
    sum(t.amount)::number(18,2) as net_amount,
    count_if(t.is_late_arriving)::number(38,0) as late_arriving_count
from {{ ref('fact_transaction') }} t
left join {{ ref('dim_transaction_type') }} tt on tt.transaction_type_key = t.transaction_type_key
left join {{ ref('dim_district') }} d on d.district_key = t.branch_district_key
where not t.is_deleted
group by 1, 2, 3, 4, 5, 6, 7, 8
