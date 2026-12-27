-- The SEC has changed its date format before. A swapped day and month would pick the wrong newest filing.
select filing_id, filing_date, source_period
from {{ ref('stg_form_adv__filings') }}
where to_char(filing_date, 'YYYY-MM') <> source_period
