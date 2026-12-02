from pydantic import BaseModel, ConfigDict


class StrictModel(BaseModel):
    """Request models reject unknown fields (e.g. database_name, service_name)."""

    model_config = ConfigDict(extra="forbid")
