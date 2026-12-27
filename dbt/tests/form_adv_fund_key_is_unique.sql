-- Also fails if the two adviser lists ever disagree about a filing they share.
select filing_id, fund_id
from {{ ref('stg_form_adv__private_funds') }}
group by 1, 2
having count(*) > 1
