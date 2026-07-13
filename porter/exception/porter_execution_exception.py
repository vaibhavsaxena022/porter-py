class PorterExecutionException(Exception):
    """
    Raised when execution of a PORTER job fails
    """

    def __init__(self, job_id: str, error: str):
        self.job_id = job_id
        self.error = error
        super().__init__(error)
