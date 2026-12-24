-- One row for every parcel a seller has sent. Only one delivery company tells what became of its
-- parcels, so the others have no times and no cost.
with shipments as (
    {{ present('shipments') }}
),

parcels as (
    {{ present('parcels') }}
)

select
    shipments.id as shipment_id, shipments.order_id, shipments.seller_id,
    shipments.carrier, shipments.tracking_number, shipments.status,
    {{ stored('shipments.created_at') }} as sent_at,
    {{ stored('parcels.accepted_at') }} as accepted_at,
    {{ stored('parcels.delivered_at') }} as delivered_at,
    -- From the seconds, because the engines do not agree on what a difference in hours is.
    cast(
        {{ dbt.datediff('parcels.accepted_at', 'parcels.delivered_at', 'second') }} / 3600.0
        as decimal(8, 1)
    ) as hours_on_the_way,
    parcels.weight_g, parcels.cost
from shipments
left join parcels on parcels.tracking_number = shipments.tracking_number
