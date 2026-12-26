-- The submission type and the offering's own flag must tell the same story.
select accession_number, submission_type, is_amendment, previous_accession_number
from {{ ref('stg_form_d__submissions') }}
join {{ ref('stg_form_d__offerings') }} using (accession_number)
where is_amendment <> (submission_type = 'D/A')
    or is_amendment <> (previous_accession_number is not null)
