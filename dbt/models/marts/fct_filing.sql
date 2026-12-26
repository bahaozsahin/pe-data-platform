with issuers as (
    -- One row per filing, so further issuers cannot repeat its amounts.
    select
        accession_number,
        max(cik) filter (where is_primary_issuer) as cik,
        count(*) as issuer_count
    from {{ ref('stg_form_d__issuers') }}
    group by 1
)

select
    accession_number,
    s.file_number,
    i.cik,
    i.issuer_count,
    s.submission_type,
    o.is_amendment,
    o.previous_accession_number,
    s.filing_date,
    o.first_sale_date,
    o.is_first_sale_yet_to_occur,
    o.industry_group,
    o.investment_fund_type,
    o.total_offering_amount,
    o.is_offering_amount_indefinite,
    o.total_amount_sold,
    o.total_remaining,
    o.minimum_investment,
    o.investor_count,
    o.source_period
from {{ ref('stg_form_d__offerings') }} o
join {{ ref('stg_form_d__submissions') }} s using (accession_number)
left join issuers i using (accession_number)
