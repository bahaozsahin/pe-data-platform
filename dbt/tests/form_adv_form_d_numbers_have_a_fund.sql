-- Every reported Form D number belongs to exactly one fund of the same filing.
select n.filing_id, n.reference_id, n.file_number
from {{ ref('stg_form_adv__form_d_numbers') }} n
left join {{ ref('stg_form_adv__private_funds') }} f using (filing_id, reference_id)
group by 1, 2, 3
having count(f.fund_id) <> 1
