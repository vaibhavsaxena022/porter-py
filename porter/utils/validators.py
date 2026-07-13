import re

_JOB_ID_PATTERN = re.compile(
    r"^[a-zA-Z0-9]+_[0-9a-zA-Z]{8}-"
    r"[0-9a-zA-Z]{4}-"
    r"[0-9a-zA-Z]{4}-"
    r"[0-9a-zA-Z]{4}-"
    r"[0-9a-zA-Z]{12}$"
)

def is_job_id(value: str) -> bool:
    """
    Validates whether a string matches PORTER jobId format
    """
    if not value:
        return False
    return bool(_JOB_ID_PATTERN.match(value))
