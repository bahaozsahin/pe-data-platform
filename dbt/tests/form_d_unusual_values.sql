-- Worth a look, but no reason to stop a build.
{{ config(severity='warn') }}
select accession_number, 'filed outside its period' as problem
from {{ ref('stg_form_d__submissions') }}
where to_char(filing_date, 'YYYY-"Q"Q') <> source_period
union all
select accession_number, 'CIK is not 10 digits'
from {{ ref('stg_form_d__issuers') }}
where cik !~ '^\d{10}$'
union all
select accession_number, 'malformed previous accession number'
from {{ ref('stg_form_d__offerings') }}
where previous_accession_number !~ '^\d{10}-\d{2}-\d{6}$'
union all
select accession_number, 'sold more than offered'
from {{ ref('stg_form_d__offerings') }}
where total_amount_sold > total_offering_amount
