{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='event_id',
        on_schema_change='fail',
    )
}}

with events as (
    select * from {{ ref('stg_ev_iot__charging_events') }}
    {% if is_incremental() %}
        -- Look back one day so late events are picked up; the merge on event_id keeps reruns safe.
        where silver_processed_at >= (select max(t.silver_processed_at) - interval 1 day from {{ this }} as t)
    {% endif %}
),

zones as (
    select * from {{ ref('dim_transmission_zones') }}
)

select
    events.event_id,
    zones.zone_sk,
    events.transmission_zone,
    events.station_id,
    events.plz,
    events.user_pseudo_id,
    events.vehicle_pseudo_id,
    cast(events.kwh_delivered as double) as kwh_delivered,
    cast(events.kwh_delivered / 1000.0 as double) as mwh_delivered,
    events.event_timestamp_utc,
    events.interval_start_utc,
    events.event_date,
    events.silver_processed_at
from events
inner join zones
    on events.transmission_zone = zones.transmission_zone
