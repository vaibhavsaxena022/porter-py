from dataclasses import dataclass

from porter.repository.enum.job_status import JobStatus

@dataclass
class JobConfigFallbackDto:
    job_id: str
    executor_name: str
    payload: object
    send_with_payload: bool
    job_status: JobStatus
