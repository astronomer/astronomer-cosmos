{{
  config(
    materialized="incremental",
    unique_key="id",
    incremental_strategy="merge",
  )
}}

select
    id,
    event_name,
    event_ts
from {{ ref("events") }}

{% if is_incremental() %}
where event_ts > (select coalesce(max(event_ts), '1970-01-01'::timestamp_ntz) from {{ this }})
{% endif %}
