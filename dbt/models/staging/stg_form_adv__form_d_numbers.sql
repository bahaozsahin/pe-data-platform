-- UNION drops the exact copies of filings that appear in both adviser lists.
{% for advisers in ['ia', 'era'] %}
select
    {{ clean('FilingID') }}::bigint as filing_id,
    {{ clean('ReferenceID') }}::bigint as reference_id,
    {{ clean('Form D File Number') }} as file_number,
    _period as source_period,
    _source_file as source_file,
    _source_version as source_version
from {{ source('form_adv', advisers ~ '_schedule_d_7b1a22') }}
{{ 'union' if not loop.last }}
{% endfor %}
