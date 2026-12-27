with current_funds as (
    -- A fund is current while the newest filing of its adviser still lists it.
    -- Several advisers can list one fund. The newest of them wins, so no fund counts twice.
    select distinct on (f.fund_id)
        f.fund_id,
        f.filing_id
    from {{ ref('stg_form_adv__private_funds') }} f
    join {{ ref('dim_adviser') }} a on a.newest_filing_id = f.filing_id
    order by f.fund_id, a.newest_filing_date desc, f.filing_id desc
)

select
    f.filing_id,
    f.fund_id,
    s.crd_number,
    s.filing_date,
    c.fund_id is not null as is_current,
    f.gross_asset_value,
    f.minimum_investment,
    f.owner_count,
    f.source_period
from {{ ref('stg_form_adv__private_funds') }} f
join {{ ref('stg_form_adv__filings') }} s using (filing_id)
left join current_funds c on c.fund_id = f.fund_id and c.filing_id = f.filing_id
