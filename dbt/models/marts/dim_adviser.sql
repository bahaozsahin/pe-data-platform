-- The newest filing describes the adviser. Filing numbers break ties on the same day.
select distinct on (crd_number)
    crd_number,
    sec_file_number,
    adviser_type,
    legal_name,
    business_name,
    city,
    state,
    country,
    regulatory_assets,
    employee_count,
    filing_date as newest_filing_date,
    filing_id as newest_filing_id
from {{ ref('stg_form_adv__filings') }}
order by crd_number, filing_date desc, filing_id desc
