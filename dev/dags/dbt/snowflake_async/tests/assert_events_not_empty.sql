select 1
from {{ ref("events") }}
having count(*) = 0
