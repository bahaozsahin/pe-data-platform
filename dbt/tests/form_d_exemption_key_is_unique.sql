select accession_number, exemption_code
from {{ ref('bridge_filing_exemption') }}
group by 1, 2
having count(*) > 1
