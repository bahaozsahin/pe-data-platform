-- A malformed adviser row is set aside, so its funds have no adviser and stay out of the marts.
-- A few such filings warn. Many mean the link itself broke. Count filings, because one can list
-- thousands of funds.
{{ config(warn_if='>0', error_if='>10') }}

select distinct filing_id
from {{ ref('stg_form_adv__private_funds') }}
left join {{ ref('stg_form_adv__filings') }} s using (filing_id)
where s.filing_id is null
