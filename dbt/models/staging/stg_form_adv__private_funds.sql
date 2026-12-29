-- UNION drops the exact copies of filings that appear in both adviser lists.
-- The archive version stays out: a republished month can replace one list and keep the other.
{% for advisers in ['ia', 'era'] %}
select
    {{ clean('FilingID') }}::bigint as filing_id,
    {{ clean('Fund ID') }} as fund_id,
    {{ clean('ReferenceID') }}::bigint as reference_id,
    {{ clean('Fund Name') }} as fund_name,
    {{ clean('Fund Type') }} as fund_type,
    {{ clean('Fund Type Other') }} as fund_type_other,
    {{ clean('State') }} as jurisdiction_state,
    {{ clean('Country') }} as jurisdiction_country,
    {{ clean('3(c)(1) Exclusion') }}::boolean as uses_3c1_exclusion,
    {{ clean('3(c)(7) Exclusion') }}::boolean as uses_3c7_exclusion,
    {{ clean('Master Fund') }}::boolean as is_master_fund,
    {{ clean('Feeder Fund') }}::boolean as is_feeder_fund,
    {{ clean('Master Fund ID') }} as master_fund_id,
    {{ clean('Fund of Funds') }}::boolean as is_fund_of_funds,
    {{ clean('Gross Asset Value') }}::numeric as gross_asset_value,
    {{ clean('Minimum Investment') }}::numeric as minimum_investment,
    {{ clean('Owners') }}::integer as owner_count,
    _period as source_period
from {{ source('form_adv', advisers ~ '_schedule_d_7b1') }}
{{ 'union' if not loop.last }}
{% endfor %}
