-- The issuer join must neither lose nor repeat a filing, an amount or a company.
{% set totals %}
    count(*) as filings, sum(total_amount_sold) as sold, sum(total_offering_amount) as offered
{% endset %}
select source_period, is_amendment, 'filings or amounts differ' as problem
from (select source_period, is_amendment, {{ totals }} from {{ ref('stg_form_d__offerings') }} group by 1, 2) s
full join (select source_period, is_amendment, {{ totals }} from {{ ref('fct_offering') }} group by 1, 2) f
    using (source_period, is_amendment)
where (s.filings, s.sold, s.offered) is distinct from (f.filings, f.sold, f.offered)
union all
select null, null, 'issuers differ'
where (select count(distinct cik) from {{ ref('stg_form_d__issuers') }})
    <> (select count(*) from {{ ref('dim_issuer') }})
