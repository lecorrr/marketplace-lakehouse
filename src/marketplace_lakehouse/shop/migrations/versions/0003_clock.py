"""When the simulated shop's clock moved on."""

from alembic import op

revision = "0003"
down_revision = "0002"

# A day is played within a second. What the database's log and the lake note about it carries the
# real time, and this says what time it was in the shop then.
SCHEMA = """
CREATE TABLE simulation.clock (
    since timestamptz PRIMARY KEY,
    shop_time timestamptz NOT NULL CONSTRAINT clock_shows_a_time_once UNIQUE
);
"""


def upgrade() -> None:
    op.execute(SCHEMA)
