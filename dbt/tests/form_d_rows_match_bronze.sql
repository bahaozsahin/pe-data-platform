-- Staging keeps every bronze row of every period.
{% for model, table in [
    ('stg_form_d__submissions', 'formdsubmission'),
    ('stg_form_d__issuers', 'issuers'),
    ('stg_form_d__offerings', 'offering'),
] %}
select '{{ model }}' as model, period, s.n as staging_rows, b.n as bronze_rows
from (select source_period as period, count(*) as n from {{ ref(model) }} group by 1) s
full join (select _period as period, count(*) as n from {{ source('form_d', table) }} group by 1) b
    using (period)
where s.n is distinct from b.n
{{ 'union all' if not loop.last }}
{% endfor %}
