with source as (
    select * from {{ source('ev_iot', 'ev_charging') }}
)

select
    event_id,
    station_id,
    transmission_zone,
    plz,
    user_pseudo_id,
    vehicle_pseudo_id,
    kwh_delivered,
    event_ts as event_timestamp_utc,
    interval_start_15min as interval_start_utc,
    to_date(event_ts) as event_date,
    silver_processed_at
from source
