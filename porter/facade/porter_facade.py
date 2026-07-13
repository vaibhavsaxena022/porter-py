from typing import List
from datetime import datetime

from porter.repository.enum.job_status import JobStatus

class PorterFacade:
    def __init__(
        self,
        job_repository,
        job_config_fallback_repository,
        porter_executors: list
    ):
        self.job_repository = job_repository
        self.job_config_fallback_repository = job_config_fallback_repository
        self.porter_executors = porter_executors

    def close_consumers(self):
        """
        Close all active PORTER consumers
        """
        for porter_executor in self.porter_executors:
            porter_executor.close_consumer()

    def get_remaining_jobs_between(
        self,
        start_time: datetime,
        end_time: datetime,
        error_message: str,
        is_done: bool
    ) -> List[str]:
        jobs = self.job_repository.find_jobs_by_created_at_between_and_error_message_and_is_done(
            start_time=start_time,
            end_time=end_time,
            error_message=error_message,
            is_done=is_done
        )
        return [job.get("jobId") for job in jobs]

    def get_fallback_jobs(self, job_status: JobStatus) -> list:
        return self.job_config_fallback_repository.find_by_job_status_order_by_created_at_desc(
            job_status
        )
