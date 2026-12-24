"""Writes down what dbt would send to an engine on AWS, without the engine.

Runs in dbt's own environment: python compile_without.py <engine> <folder for what is compiled>
"""

import sys
from importlib import import_module

from dbt.cli.main import dbtRunner

engine, folder = sys.argv[1:]

# dbt asks which tables there are already. There are none.
adapter = getattr(import_module(f"dbt.adapters.{engine}"), f"{engine.capitalize()}Adapter")
adapter.list_relations_without_caching = lambda *_: []

done = dbtRunner().invoke(
    ["compile", "--quiet", "--target", engine, "--no-populate-cache", "--target-path", folder]
)
sys.exit(0 if done.success else 1)
