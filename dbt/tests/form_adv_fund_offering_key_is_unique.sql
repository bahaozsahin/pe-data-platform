select fund_id, file_number
from {{ ref('bridge_fund_offering') }}
group by 1, 2
having count(*) > 1
