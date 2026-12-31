select
    id::integer as id,
    event_name::varchar as event_name,
    event_ts::timestamp_ntz as event_ts
from {{ ref("raw_events") }}
