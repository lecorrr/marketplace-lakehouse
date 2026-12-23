"""Writes down what dbt would send to Redshift, without a Redshift.

Runs in dbt's own environment: python compile_for_redshift.py <folder for what is compiled>
"""

import sys

from dbt.adapters.redshift import RedshiftAdapter
from dbt.cli.main import dbtRunner

# dbt asks which tables there are already. There are none.
RedshiftAdapter.list_relations_without_caching = lambda *_: []

done = dbtRunner().invoke(
    [
        "compile",
        "--quiet",
        "--target",
        "redshift",
        "--no-populate-cache",
        "--target-path",
        sys.argv[1],
    ]
)
sys.exit(0 if done.success else 1)
