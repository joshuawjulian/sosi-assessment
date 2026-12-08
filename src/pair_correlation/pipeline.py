class InputError(Exception):
    """Exception raised for errors in the input."""

    def __init__(self, message: str) -> None:
        super().__init__(message)


def run(entities: str, output: str) -> None:
    """Run the pair-correlation ETL pipeline."""
    pass
