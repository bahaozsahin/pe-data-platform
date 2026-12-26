select
    {{ clean('ACCESSIONNUMBER') }} as accession_number,
    {{ clean('FILE_NUM') }} as file_number,
    to_date({{ clean('FILING_DATE') }}, 'DD-MON-YYYY') as filing_date,
    {{ clean('SIC_CODE') }} as sic_code,
    {{ clean('SUBMISSIONTYPE') }} as submission_type,
    _period as source_period,
    _source_file as source_file,
    _source_version as source_version
from {{ source('form_d', 'formdsubmission') }}
