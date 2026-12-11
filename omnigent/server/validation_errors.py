"""Safe request validation error details."""

from collections.abc import Iterable, Mapping
from typing import Any

from fastapi.encoders import jsonable_encoder


def validation_error_details(errors: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Return validation diagnostics without the submitted input or context."""
    return jsonable_encoder(
        [{key: error[key] for key in ("type", "loc", "msg")} for error in errors]
    )
