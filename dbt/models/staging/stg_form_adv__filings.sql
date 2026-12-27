-- An adviser that moves from exempt to registered can appear in both lists with one filing.
-- The registered row wins because it says more.
with registered as (
    select
        {{ clean('FilingID') }}::bigint as filing_id,
        {{ clean('1E1') }} as crd_number,
        {{ clean('1D') }} as sec_file_number,
        'Registered' as adviser_type,
        {{ clean('1A') }} as legal_name,
        {{ clean('1B1') }} as business_name,
        {{ clean('1F1-City') }} as city,
        {{ clean('1F1-State') }} as state,
        {{ clean('1F1-Country') }} as country,
        -- Some months add a time of day, in two formats. Only the date is in every file.
        to_date({{ clean('DateSubmitted') }}, 'MM/DD/YYYY') as filing_date,
        {{ clean('5F2c') }}::numeric as regulatory_assets,
        {{ clean('5A') }}::integer as employee_count,
        _period as source_period,
        _source_file as source_file,
        _source_version as source_version
    from {{ source('form_adv', 'ia_adv_base_a') }}
),

exempt as (
    select
        {{ clean('FilingID') }}::bigint as filing_id,
        {{ clean('1E1') }} as crd_number,
        {{ clean('1D') }} as sec_file_number,
        'Exempt reporting' as adviser_type,
        {{ clean('1A') }} as legal_name,
        {{ clean('1B1') }} as business_name,
        {{ clean('1F1-City') }} as city,
        {{ clean('1F1-State') }} as state,
        {{ clean('1F1-Country') }} as country,
        to_date({{ clean('DateSubmitted') }}, 'MM/DD/YYYY') as filing_date,
        -- Exempt advisers do not answer Item 5.
        null::numeric as regulatory_assets,
        null::integer as employee_count,
        _period as source_period,
        _source_file as source_file,
        _source_version as source_version
    from {{ source('form_adv', 'era_adv_base') }}
)

select * from registered
union all
select * from exempt
where not exists (select 1 from registered where registered.filing_id = exempt.filing_id)
