select s.accession_number, count(i.accession_number) as primary_issuers
from {{ ref('stg_form_d__submissions') }} s
left join {{ ref('stg_form_d__issuers') }} i
    on i.accession_number = s.accession_number and i.is_primary_issuer
group by 1
having count(i.accession_number) <> 1
