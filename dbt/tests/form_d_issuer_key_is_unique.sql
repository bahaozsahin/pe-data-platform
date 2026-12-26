select accession_number, issuer_sequence
from {{ ref('stg_form_d__issuers') }}
group by 1, 2
having count(*) > 1
