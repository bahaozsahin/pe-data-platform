-- An adviser that moves from exempt to registered can appear in both lists with one filing.
-- The registered row wins because it says more.
with filings as (
    {% for table, adviser_type in [
        ('ia_adv_base_a', 'Registered'),
        ('era_adv_base', 'Exempt reporting'),
    ] %}
    select
        {{ clean('FilingID') }}::bigint as filing_id,
        {{ clean('1E1') }} as crd_number,
        {{ clean('1D') }} as sec_file_number,
        '{{ adviser_type }}' as adviser_type,
        {{ clean('1A') }} as legal_name,
        {{ clean('1B1') }} as business_name,
        {{ clean('1F1-City') }} as city,
        {{ clean('1F1-State') }} as state,
        {{ clean('1F1-Country') }} as country,
        -- Some months add a time of day, in two formats. Only the date is in every file.
        to_date({{ clean('DateSubmitted') }}, 'MM/DD/YYYY') as filing_date,
        -- Exempt advisers do not answer Item 5.
        {{ clean('5F2c') if adviser_type == 'Registered' else 'null' }}::numeric as regulatory_assets,
        {{ clean('5A') if adviser_type == 'Registered' else 'null' }}::integer as employee_count,
        _period as source_period,
        _source_file as source_file,
        _source_version as source_version
    from {{ source('form_adv', table) }}
    {{ 'union all' if not loop.last }}
    {% endfor %}
)

select distinct on (filing_id) *
from filings
order by filing_id, adviser_type desc
