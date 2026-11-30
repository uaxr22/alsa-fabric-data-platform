"""ALSA enterprise data platform (fictitious) - reusable data engineering components for Microsoft Fabric.

The package is deliberately environment-agnostic: the same code runs inside Fabric notebooks
(Delta tables in OneLake lakehouses) and locally / in CI (Parquet on local disk) so that every
transformation is unit-testable before it is deployed.
"""

__version__ = "1.4.0"
