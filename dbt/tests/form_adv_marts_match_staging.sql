-- No join may lose or repeat a fund, an adviser or an amount.
-- Funds whose filing was set aside are left out here. form_adv_funds_have_a_filing reports them.
with funds as (
    select f.*
    from {{ ref('stg_form_adv__private_funds') }} f
    join {{ ref('stg_form_adv__filings') }} using (filing_id)
)

select 'funds or amounts differ' as problem
where (select (count(*), sum(gross_asset_value)) from funds)
    is distinct from (select (count(*), sum(gross_asset_value)) from {{ ref('fct_fund_snapshot') }})
union all
select 'advisers differ'
where (select count(distinct crd_number) from {{ ref('stg_form_adv__filings') }})
    <> (select count(*) from {{ ref('dim_adviser') }})
union all
select 'private funds differ'
where (select count(distinct fund_id) from funds)
    <> (select count(*) from {{ ref('dim_private_fund') }})
union all
-- Every fund in an adviser's newest filing has exactly one current row.
select 'current funds differ'
where (
    select count(distinct fund_id)
    from funds f
    join {{ ref('dim_adviser') }} a on a.newest_filing_id = f.filing_id
) <> (select count(*) from {{ ref('fct_fund_snapshot') }} where is_current)
union all
select 'a fund has several current rows'
from {{ ref('fct_fund_snapshot') }}
where is_current
group by fund_id
having count(*) > 1
