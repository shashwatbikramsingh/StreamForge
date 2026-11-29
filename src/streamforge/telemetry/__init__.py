"""
StreamForge Telemetry Package.

Provides decoupled, production-grade observability components for Kafka stream
processing, including out-of-band partition lag observation.
"""

from streamforge.telemetry.lag_observer import (
    BackgroundLagObserver,
    calculate_partition_lag,
)

__all__ = [
    "BackgroundLagObserver",
    "calculate_partition_lag",
]
