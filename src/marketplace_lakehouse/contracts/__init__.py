"""What the sources share with the lake: one TOML file per table, in a folder per source.

The files are the only place a table's columns are listed. The shop's database grants, the
publication for change capture, the queries, the Arrow types, the rules for data from outside and
the lake's tables are all derived from them.
"""

from marketplace_lakehouse.contracts.model import (
    SOURCES,
    Column,
    Load,
    Source,
    TableContract,
    load_contracts,
)

# The publication in the shop's database that shares the columns of tables under change capture.
PUBLICATION = "lake"

__all__ = [
    "PUBLICATION",
    "SOURCES",
    "Column",
    "Load",
    "Source",
    "TableContract",
    "load_contracts",
]
