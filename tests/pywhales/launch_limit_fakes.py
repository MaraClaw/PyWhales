"""The launch policy the limit tests share."""

from pywhales.inventory import InspectionPolicy


def policy(limit: int) -> InspectionPolicy:
    return InspectionPolicy(
        max_references=1, max_argv_bytes=limit, max_response_bytes=1
    )
