-- Names and addresses change. The newest filing wins, with fixed tie-breaks for the same day.
select distinct on (cik)
    cik,
    entity_name,
    entity_type,
    jurisdiction,
    city,
    state_or_country_code,
    state_or_country,
    filing_date as newest_filing_date,
    accession_number as newest_accession_number
from {{ ref('stg_form_d__issuers') }}
join {{ ref('stg_form_d__submissions') }} using (accession_number)
order by cik, filing_date desc, accession_number desc, issuer_sequence
