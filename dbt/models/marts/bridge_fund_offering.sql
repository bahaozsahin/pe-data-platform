-- The newest filing that lists the fund decides, so a corrected number replaces the old one.
-- Numbers of offerings that are not loaded, mostly from before 2025, stay in staging.
select
    d.fund_id,
    n.file_number
from {{ ref('dim_private_fund') }} d
join {{ ref('stg_form_adv__private_funds') }} f
    on f.fund_id = d.fund_id and f.filing_id = d.newest_filing_id
join {{ ref('stg_form_adv__form_d_numbers') }} n
    on n.filing_id = f.filing_id and n.reference_id = f.reference_id
join {{ ref('fct_offering') }} o on o.file_number = n.file_number
