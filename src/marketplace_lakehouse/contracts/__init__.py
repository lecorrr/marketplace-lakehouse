"""What the shop shares with the lake: one TOML file per table under `shop/`.

The files are the only place a table's columns are listed. The database grants, the publication
for change capture, the queries, the Arrow types and the lake's tables are all derived from them.
"""

from marketplace_lakehouse.contracts.model import Column, Load, TableContract, load_contracts

# The publication in the shop's database that shares the columns of tables under change capture.
PUBLICATION = "lake"

__all__ = ["PUBLICATION", "Column", "Load", "TableContract", "load_contracts"]
