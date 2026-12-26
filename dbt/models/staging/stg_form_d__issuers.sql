select
    {{ clean('ACCESSIONNUMBER') }} as accession_number,
    {{ clean('ISSUER_SEQ_KEY') }}::integer as issuer_sequence,
    {{ clean('IS_PRIMARYISSUER_FLAG') }}::boolean as is_primary_issuer,
    -- Some CIKs arrive without leading zeros. A plain lpad would cut a longer value.
    lpad({{ clean('CIK') }}, greatest(length({{ clean('CIK') }}), 10), '0') as cik,
    {{ clean('ENTITYNAME') }} as entity_name,
    {{ clean('ENTITYTYPE') }} as entity_type,
    {{ clean('ENTITYTYPEOTHERDESC') }} as entity_type_other,
    {{ clean('JURISDICTIONOFINC') }} as jurisdiction,
    {{ clean('CITY') }} as city,
    {{ clean('STATEORCOUNTRY') }} as state_or_country_code,
    {{ clean('STATEORCOUNTRYDESCRIPTION') }} as state_or_country,
    {{ clean('YEAROFINC_TIMESPAN_CHOICE') }} as incorporation_timespan,
    {{ clean('YEAROFINC_VALUE_ENTERED') }}::integer as incorporation_year,
    _period as source_period,
    _source_file as source_file,
    _source_version as source_version
from {{ source('form_d', 'issuers') }}
