select
    accession_number,
    exemption_code
from {{ ref('stg_form_d__offerings') }},
    regexp_split_to_table(federal_exemptions, '\s*,\s*') as exemption_code
