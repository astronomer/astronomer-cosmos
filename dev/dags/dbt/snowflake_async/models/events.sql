{{ config(materialized="table") }}

select
    id,
    event_name,
    event_ts
from {{ ref("stg_events") }}
