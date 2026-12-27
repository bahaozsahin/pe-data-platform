-- Staging keeps every filing, fund and Form D number of every month, once.
{% for model, tables, key in [
    ('stg_form_adv__filings', ['ia_adv_base_a', 'era_adv_base'], '"FilingID"'),
    ('stg_form_adv__private_funds', ['ia_schedule_d_7b1', 'era_schedule_d_7b1'], '"FilingID", "Fund ID"'),
    ('stg_form_adv__form_d_numbers', ['ia_schedule_d_7b1a22', 'era_schedule_d_7b1a22'],
     '"FilingID", "ReferenceID", "Form D File Number"'),
] %}
select '{{ model }}' as model, period, s.n as staging_rows, b.n as bronze_rows
from (select source_period as period, count(*) as n from {{ ref(model) }} group by 1) s
full join (
    select _period as period, count(*) as n
    from (
        {% for table in tables %}
        select {{ key }}, _period from {{ source('form_adv', table) }}
        {{ 'union' if not loop.last }}
        {% endfor %}
    ) filed
    group by 1
) b using (period)
where s.n is distinct from b.n
{{ 'union all' if not loop.last }}
{% endfor %}
