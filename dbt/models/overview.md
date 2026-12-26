{% docs __overview__ %}

# Private markets data platform

These are the tables behind the
[Form D fundraising dashboard](https://github.com/bahaozsahin/pe-data-platform). They hold what
companies and funds told the SEC when they raised money privately.

**Start here**

- [fct_offering](#!/model/model.pe_platform.fct_offering): one row per filing, with the amounts
- [dim_issuer](#!/model/model.pe_platform.dim_issuer): one row per company or fund that raised money
- The round button at the bottom right draws how the tables depend on each other

**How the data gets here**

1. Dagster downloads the SEC's quarterly files and loads them into Postgres unchanged (`bronze`).
2. The `staging` models turn text into dates, numbers and clean IDs.
3. The `marts` models build the two tables above. Superset reads only these.

Each model page lists its columns, its tests and its SQL. The
[project page](https://github.com/bahaozsahin/pe-data-platform) shows how to run everything.

{% enddocs %}
