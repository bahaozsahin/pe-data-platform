-- The newest filing that reports the fund describes it.
select distinct on (fund_id)
    fund_id,
    fund_name,
    fund_type,
    fund_type_other,
    jurisdiction_state,
    jurisdiction_country,
    uses_3c1_exclusion,
    uses_3c7_exclusion,
    is_master_fund,
    is_feeder_fund,
    master_fund_id,
    is_fund_of_funds,
    filing_date as newest_filing_date,
    filing_id as newest_filing_id
from {{ ref('stg_form_adv__private_funds') }}
join {{ ref('stg_form_adv__filings') }} using (filing_id)
order by fund_id, filing_date desc, filing_id desc
