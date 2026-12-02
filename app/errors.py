class ApiError(Exception):
    """An expected, client-visible failure. Converted to JSON at the API boundary."""

    def __init__(self, status: int, detail: str, **extra: object) -> None:
        super().__init__(detail)
        self.status = status
        self.detail = detail
        self.extra = extra


def conflict(detail: str, conflicts: list[dict]) -> ApiError:
    return ApiError(409, detail, conflicts=conflicts)


def unavailable(service: str, exc: Exception) -> ApiError:
    return ApiError(503, f"{service} unavailable: {str(exc).splitlines()[0] if str(exc) else type(exc).__name__}")
