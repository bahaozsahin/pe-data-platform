-- Every reported Form D number belongs to one fund of the same filing. A few without one warn,
-- because the fund's own row can be malformed and set aside. Many mean the link itself broke.
{{ config(warn_if='>0', error_if='>100') }}

select n.filing_id, n.reference_id, n.file_number
from {{ ref('stg_form_adv__form_d_numbers') }} n
left join {{ ref('stg_form_adv__private_funds') }} f using (filing_id, reference_id)
where f.fund_id is null
