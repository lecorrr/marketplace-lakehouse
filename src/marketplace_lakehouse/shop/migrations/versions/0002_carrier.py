"""The delivery company's records, and which version of the simulator opened the shop."""

from alembic import op

revision = "0002"
down_revision = "0001"

# The company's own data. The shop and the lake see it through the company's API only; it is in
# this database so that a simulated day is one transaction.
SCHEMA = """
CREATE SCHEMA carrier;
CREATE TABLE carrier.parcels (
    id bigint PRIMARY KEY,
    tracking_number text NOT NULL CONSTRAINT parcels_one_per_tracking_number UNIQUE,
    status text NOT NULL CONSTRAINT parcels_status_is_known
        CHECK (status IN ('accepted', 'in_transit', 'at_branch', 'delivered')),
    weight_g integer NOT NULL CONSTRAINT parcels_weight_is_positive CHECK (weight_g > 0),
    cost numeric(12, 2) NOT NULL CONSTRAINT parcels_cost_is_positive CHECK (cost > 0),
    recipient_name text NOT NULL,
    recipient_phone text NOT NULL,
    accepted_at timestamptz NOT NULL,
    -- Null until it happens.
    delivered_at timestamptz,
    updated_at timestamptz NOT NULL,
    CONSTRAINT parcels_delivered_have_a_time
        CHECK ((status = 'delivered') = (delivered_at IS NOT NULL))
);
-- For the API's pages, which are in this order.
CREATE INDEX parcels_by_change ON carrier.parcels (updated_at, id);

-- The same inputs give the same shop only with the same simulator.
ALTER TABLE simulation.progress ADD COLUMN simulator integer NOT NULL DEFAULT 1;
ALTER TABLE simulation.progress ALTER COLUMN simulator DROP DEFAULT;
"""


def upgrade() -> None:
    op.execute(SCHEMA)
