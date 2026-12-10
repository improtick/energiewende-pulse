with zones as (
    select * from {{ ref('transmission_zones') }}
)

select
    {{ dbt_utils.generate_surrogate_key(['transmission_zone']) }} as zone_sk,
    transmission_zone,
    operator_company,
    hq_city,
    main_states
from zones
