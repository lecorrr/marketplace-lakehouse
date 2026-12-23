"""Python loads this when it starts, if it finds it. The tests put this folder on dbt's path."""

import pretended_driver  # type: ignore[import-not-found]  # it is beside this file
import redshift_connector

redshift_connector.connect = pretended_driver.connect
