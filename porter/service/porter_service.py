import socket
from datetime import datetime

class PorterService:
    def __init__(self, job_repository, server_port: int):
        self.job_repository = job_repository
        self.server_port = server_port

    def log_job_status(self, job_id: str, error: str, is_done: bool):
        job = self.job_repository.find_by_id(job_id)
        if not job:
            raise Exception(f"Job with jobId {job_id} not found")

        job.is_done = is_done
        job.error_message = error
        job.updated_at = datetime.utcnow()

        host = socket.gethostbyname(socket.gethostname())
        job.executed_by = f"{host}:{self.server_port}"

        self.job_repository.save(job)
