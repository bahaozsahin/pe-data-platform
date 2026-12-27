# Explore the data

Start the project with the [quick start](../README.md#try-it), then open a database prompt:

```sh
docker compose exec postgres psql -U warehouse -d warehouse
```

`marts.fct_filing` has one row per filing and `marts.fct_offering` one row per offering, with its newest
amounts. `marts.dim_issuer`, `marts.dim_industry` and `marts.dim_exemption` describe them. The
[data model](../README.md#data-model) shows how they connect.

## Which sectors file the most new offerings?

```sql
SELECT sector, count(*) AS new_offerings,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY total_amount_sold)
           FILTER (WHERE total_amount_sold > 0) AS median_sold
FROM marts.fct_filing
JOIN marts.dim_industry USING (industry_group)
WHERE NOT is_amendment
GROUP BY sector
ORDER BY new_offerings DESC;
```

## Who may advertise their offering?

Rule 506(c) lets an issuer advertise to the public if every buyer is an accredited investor. From
2025-Q1 through 2026-Q3, 11% of new offerings used it: 4.5% of venture capital funds, but 15% of
companies and others outside pooled funds.

```sql
SELECT investment_fund_type, count(*) AS new_offerings,
       round(100.0 * count(e.exemption_code) / count(*), 1) AS percent_506c
FROM marts.fct_filing f
LEFT JOIN marts.bridge_filing_exemption e
       ON e.accession_number = f.accession_number AND e.exemption_code = '06c'
WHERE NOT is_amendment
GROUP BY investment_fund_type
ORDER BY new_offerings DESC;
```

## Why have so many offerings sold nothing?

Most were filed before the first sale. Form D has a checkbox for that. From 2025-Q1 through 2026-Q3,
99% of the new private equity fund offerings with no sales ticked it, and 95% across all types.

```sql
SELECT investment_fund_type, count(*) AS nothing_sold,
       round(100.0 * count(*) FILTER (WHERE is_first_sale_yet_to_occur) / count(*), 1)
           AS percent_before_first_sale
FROM marts.fct_filing
WHERE NOT is_amendment AND total_amount_sold = 0
GROUP BY investment_fund_type
ORDER BY nothing_sold DESC;
```

## What happened to offerings that started with no sales?

Of the 17,124 new offerings that first reported zero, 2,580 filed an update and 1,991 now report
sales. The other 14,544 filed nothing further, so their later sales are unknown.

```sql
SELECT count(*) AS started_at_zero,
       count(*) FILTER (WHERE filing_count > 1) AS updated,
       count(*) FILTER (WHERE total_amount_sold > 0) AS now_with_sales
FROM marts.fct_offering
WHERE notice_amount_sold = 0;
```

## How much do private funds hold?

This needs [Form ADV](operations.md#add-form-adv). By November 2026, advisers listed 43,379 private
equity funds with $12.0 trillion and 15,733 hedge funds with $17.7 trillion, borrowed money included.
`is_current` keeps one row per fund.

```sql
SELECT fund_type, count(*) AS funds, count(DISTINCT crd_number) AS advisers,
       round(sum(gross_asset_value) / 1e9) AS billions
FROM marts.fct_fund_snapshot
JOIN marts.dim_private_fund USING (fund_id)
WHERE is_current
GROUP BY fund_type
ORDER BY billions DESC;
```

## Did the same funds grow?

This compares the last filing of 2025 with the last one of 2026, for funds listed in both years.
Venture capital funds report 15% more and private equity funds 7% more. New and closed funds are left out.

```sql
WITH yearly AS (
    SELECT DISTINCT ON (fund_id, year) fund_id, year, gross_asset_value
    FROM marts.fct_fund_snapshot, extract(year FROM filing_date) AS year
    ORDER BY fund_id, year, filing_date DESC, filing_id DESC
)
SELECT fund_type, count(*) AS funds,
       round(100 * (sum(b.gross_asset_value) / sum(a.gross_asset_value) - 1), 1) AS percent_change
FROM yearly a
JOIN yearly b USING (fund_id)
JOIN marts.dim_private_fund USING (fund_id)
WHERE a.year = 2025 AND b.year = 2026
GROUP BY fund_type
ORDER BY funds DESC;
```

## Which offerings lead back to an adviser?

Funds report their Form D numbers on Form ADV, which connects the two sources. It works for 52% of the
fund offerings that started in 2025 and 13% of those from 2026. Most advisers update
Form ADV once a year, so newer offerings are linked later.

```sql
SELECT extract(year FROM notice_filing_date) AS year, count(*) AS new_fund_offerings,
       round(100.0 * count(*) FILTER (WHERE file_number IN (
           SELECT file_number FROM marts.bridge_fund_offering)) / count(*), 1) AS percent_linked
FROM marts.fct_offering
WHERE notice_filing_date IS NOT NULL AND investment_fund_type IS NOT NULL
GROUP BY year
ORDER BY year;
```

`IN` matters here. Several funds can share one offering, so a join would
[count it more than once](architecture.md#funds-and-their-offerings).

## Did funds that had sold nothing get money later?

4,348 new private equity offerings reported zero and never filed an update. 1,395 of them lead to a
fund on Form ADV, and for 1,262 of those the fund reported assets after the offering was filed. That
suggests many did raise money, but it is not proof: a fund can have had assets before, and assets
can include money that investors promised but have not paid in.

```sql
WITH started_at_zero AS (
    SELECT o.file_number, f.filing_date
    FROM marts.fct_filing f
    JOIN marts.fct_offering o USING (file_number)
    WHERE NOT f.is_amendment AND f.total_amount_sold = 0 AND o.filing_count = 1
      AND f.investment_fund_type = 'Private Equity Fund'
),
later AS (
    SELECT file_number, max(gross_asset_value) AS assets
    FROM started_at_zero z
    JOIN marts.bridge_fund_offering USING (file_number)
    JOIN marts.fct_fund_snapshot s USING (fund_id)
    WHERE s.filing_date > z.filing_date
    GROUP BY file_number
)
SELECT count(*) AS never_updated, count(assets) AS linked_to_a_fund,
       count(*) FILTER (WHERE assets > 0) AS fund_reported_assets
FROM started_at_zero
LEFT JOIN later USING (file_number);
```

## Follow one number back to the SEC

From 2025-Q1 through 2026-Q3, one coal mining notice reported $507M sold. This query traces the
filing to the archived file that supplied its row.

```sql
SELECT f.accession_number, d.entity_name, f.total_amount_sold,
       o."TOTALAMOUNTSOLD" AS bronze_text, i.source_url, i.version, i.sha256
FROM marts.fct_filing f
JOIN marts.dim_issuer d USING (cik)
JOIN bronze.form_d__offering o ON o."ACCESSIONNUMBER" = f.accession_number
JOIN ops.ingestion_file i ON (i.source, i.file_name, i.version)
                           = ('form_d', o._source_file, o._source_version)
WHERE f.accession_number = '0002125750-26-000001';
```

It is Clinch Resources Ltd., filing `0002125750-26-000001`. The
[original on sec.gov](https://www.sec.gov/Archives/edgar/data/2125750/000212575026000001/xslFormDX01/primary_doc.xml)
says the same $507,055,000. It is the value of shares issued in a merger, not cash raised.

## What the dashboards count

| On the fundraising dashboard | Meaning |
|---|---|
| New notices | The first filing of an offering. One fund can file several offerings. |
| Amendments | Later filings that update it |
| Issuers | Distinct primary issuers across the selected notices and amendments |
| Median amount sold | The middle value of new notices that report more than zero |
| Nothing sold yet | Share of new notices that report zero |

Amendments repeat the total of their offering, so never add them up. Across the seven quarters above,
summing all filings would give $21.94 trillion, compared with $1.26 trillion for new notices alone.

| On the private funds dashboard | Meaning |
|---|---|
| Private funds | Funds in the newest Form ADV filing of their adviser. Each counts once. |
| Advisers | Advisers that list at least one of those funds |
| Gross assets | What the funds hold before debts. Money that one fund puts into another counts twice. |
| Median fund | Gross assets of the middle fund, among funds that report more than zero |
| Offerings linked | Share of new fund offerings whose Form D number a fund reports on Form ADV |

Issuer names can change. `dim_issuer` uses the name in the newest filing of each CIK. The
[architecture](architecture.md#form-d-marts) explains the tables in more detail.
