with filings as (
    select
        *,
        count(*) over (partition by file_number) as filing_count,
        -- Accession numbers do not always follow the order of filings on the same day.
        accession_number in (
            select previous_accession_number from {{ ref('fct_filing') }}
            where previous_accession_number is not null
        ) as is_superseded
    from {{ ref('fct_filing') }}
),

latest as (
    select distinct on (file_number) *
    from filings
    order by file_number, filing_date desc, is_superseded, accession_number desc
)

select
    l.file_number,
    l.cik,
    l.industry_group,
    l.investment_fund_type,
    l.filing_count,
    n.accession_number as notice_accession_number,
    n.filing_date as notice_filing_date,
    n.total_amount_sold as notice_amount_sold,
    l.accession_number as latest_accession_number,
    l.filing_date as latest_filing_date,
    l.first_sale_date,
    l.total_offering_amount,
    l.is_offering_amount_indefinite,
    l.total_amount_sold,
    l.total_remaining,
    l.investor_count
from latest l
left join filings n on n.file_number = l.file_number and not n.is_amendment
