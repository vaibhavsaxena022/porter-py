class RateLimitExceededException(Exception):
    """
    Raised when rate limit is exceeded
    """
    def __init__(self, message: str):
        super().__init__(message)
