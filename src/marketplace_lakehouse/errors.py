"""Errors this package raises on purpose. The CLI prints them without a traceback."""


class LakehouseError(Exception):
    """Something is wrong that a person has to look at."""


class ConfigError(LakehouseError):
    """A setting is missing or malformed."""


class ContractError(LakehouseError):
    """A contract file is wrong, or the shop's table no longer matches it."""


class SourceError(LakehouseError):
    """The shop's database, Kafka or Kafka Connect cannot give what was asked for."""


class LakeError(LakehouseError):
    """The catalog or a table in the lake is not in the expected state."""


class ConcurrentLoadError(LakeError):
    """Another load committed to the same table first; nothing was written."""
