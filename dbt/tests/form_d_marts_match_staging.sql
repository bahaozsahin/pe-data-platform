-- No join may lose or repeat a filing, an amount, a company, an offering or an exemption.
{% set totals %}
    count(*) as filings, sum(total_amount_sold) as sold, sum(total_offering_amount) as offered
{% endset %}
select source_period, is_amendment, 'filings or amounts differ' as problem
from (select source_period, is_amendment, {{ totals }} from {{ ref('stg_form_d__offerings') }} group by 1, 2) s
full join (select source_period, is_amendment, {{ totals }} from {{ ref('fct_filing') }} group by 1, 2) f
    using (source_period, is_amendment)
where (s.filings, s.sold, s.offered) is distinct from (f.filings, f.sold, f.offered)
union all
select null, null, 'issuers differ'
where (select count(distinct cik) from {{ ref('stg_form_d__issuers') }})
    <> (select count(*) from {{ ref('dim_issuer') }})
union all
select null, null, 'offerings differ'
where (select count(distinct file_number) from {{ ref('stg_form_d__submissions') }})
    <> (select count(*) from {{ ref('fct_offering') }})
union all
select null, null, 'exemptions differ'
where (select sum(cardinality(string_to_array(federal_exemptions, ','))) from {{ ref('stg_form_d__offerings') }})
    is distinct from (select count(*) from {{ ref('bridge_filing_exemption') }})
