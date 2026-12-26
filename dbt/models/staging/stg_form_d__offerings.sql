select
    {{ clean('ACCESSIONNUMBER') }} as accession_number,
    {{ clean('ISAMENDMENT') }}::boolean as is_amendment,
    {{ clean('PREVIOUSACCESSIONNUMBER') }} as previous_accession_number,
    {{ clean('INDUSTRYGROUPTYPE') }} as industry_group,
    {{ clean('INVESTMENTFUNDTYPE') }} as investment_fund_type,
    {{ clean('IS40ACT') }}::boolean as is_40_act_fund,
    {{ clean('REVENUERANGE') }} as revenue_range,
    {{ clean('AGGREGATENETASSETVALUERANGE') }} as net_asset_value_range,
    {{ clean('FEDERALEXEMPTIONS_ITEMS_LIST') }} as federal_exemptions,
    {{ clean('SALE_DATE') }}::date as first_sale_date,
    -- Checkboxes are 'true' or blank, so blank means not checked.
    coalesce({{ clean('YETTOOCCUR') }}::boolean, false) as is_first_sale_yet_to_occur,
    coalesce({{ clean('ISEQUITYTYPE') }}::boolean, false) as offers_equity,
    coalesce({{ clean('ISDEBTTYPE') }}::boolean, false) as offers_debt,
    coalesce({{ clean('ISPOOLEDINVESTMENTFUNDTYPE') }}::boolean, false) as offers_fund_interests,
    {{ clean('MORETHANONEYEAR') }}::boolean as is_longer_than_one_year,
    {{ clean('MINIMUMINVESTMENTACCEPTED') }}::numeric as minimum_investment,
    -- 'Indefinite' is an answer, not a number. Any other text fails the build.
    coalesce({{ clean('TOTALOFFERINGAMOUNT') }} = 'Indefinite', false) as is_offering_amount_indefinite,
    nullif({{ clean('TOTALOFFERINGAMOUNT') }}, 'Indefinite')::numeric as total_offering_amount,
    {{ clean('TOTALAMOUNTSOLD') }}::numeric as total_amount_sold,
    nullif({{ clean('TOTALREMAINING') }}, 'Indefinite')::numeric as total_remaining,
    {{ clean('HASNONACCREDITEDINVESTORS') }}::boolean as has_non_accredited_investors,
    {{ clean('TOTALNUMBERALREADYINVESTED') }}::integer as investor_count,
    _period as source_period,
    _source_file as source_file,
    _source_version as source_version
from {{ source('form_d', 'offering') }}
