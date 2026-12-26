# Explore the data

Start the project with the [quick start](../README.md#try-it), then open a database prompt:

```sh
docker compose exec postgres psql -U warehouse -d warehouse
```

Two tables hold the results. `marts.fct_offering` has one row per filing, and `marts.dim_issuer` has
one row per issuer, identified by its SEC company number (CIK).

## Which industries file the most new offerings?

```sql
SELECT industry_group, count(*) AS new_offerings,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY total_amount_sold)
           FILTER (WHERE total_amount_sold > 0) AS median_sold
FROM marts.fct_offering
WHERE NOT is_amendment
GROUP BY industry_group
ORDER BY new_offerings DESC;
```

## Follow one number back to the SEC

From 2025-Q1 through 2026-Q3, one coal mining notice reported $507M sold. This query traces the
filing to the archived file that supplied its row.

```sql
SELECT f.accession_number, d.entity_name, f.total_amount_sold,
       o."TOTALAMOUNTSOLD" AS bronze_text, i.source_url, i.version, i.sha256
FROM marts.fct_offering f
JOIN marts.dim_issuer d USING (cik)
JOIN bronze.form_d__offering o ON o."ACCESSIONNUMBER" = f.accession_number
JOIN ops.ingestion_file i ON (i.source, i.file_name, i.version)
                           = ('form_d', o._source_file, o._source_version)
WHERE f.accession_number = '0002125750-26-000001';
```

It is Clinch Resources Ltd., filing `0002125750-26-000001`. The
[original on sec.gov](https://www.sec.gov/Archives/edgar/data/2125750/000212575026000001/xslFormDX01/primary_doc.xml)
says the same $507,055,000. It is the value of shares issued in a merger, not cash raised.

## What the dashboard counts

| On the dashboard | Meaning |
|---|---|
| New notices | The first filing of an offering. One fund can file several offerings. |
| Amendments | Later filings that update it |
| Issuers | Distinct primary issuers across the selected notices and amendments |
| Median amount sold | The middle value of new notices that report more than zero |
| Nothing sold yet | Share of new notices that report zero |

Amendments repeat the total of their offering, so never add them up. Across the seven quarters above,
summing all filings would give $21.94 trillion, compared with $1.26 trillion for new notices alone.

Issuer names can change. `dim_issuer` uses the name in the newest filing of each CIK. The
[architecture](architecture.md#form-d-marts) explains both tables in more detail.
