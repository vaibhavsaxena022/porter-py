import json
import socket
import time
import logging
from abc import ABC, abstractmethod
from datetime import datetime
from typing import TypeVar

from porter.utils.validators import is_job_id
from porter.exception.porter_execution_exception import PorterExecutionException

T = TypeVar("T")

class BaseExecutor(ABC):
    def __init__(
        self,
        sqs_client,
        job_repository,
        job_configuration_repository,
        porter_service,
        porter_producer,
        server_port: int,
    ):
        self.log = logging.getLogger(self.__class__.__name__)

        self.sqs_client = sqs_client
        self.job_repository = job_repository
        self.job_configuration_repository = job_configuration_repository
        self.porter_service = porter_service
        self.porter_producer = porter_producer
        self.server_port = server_port

        self.job_name: str | None = None
        self.queue_url: str | None = None
        self.consumer_running = False

    # --------------------------------------------------
    # Abstract method
    # --------------------------------------------------
    @abstractmethod
    def execute(self, job_id: str):
        """Must be implemented by concrete executors"""
        raise PorterExecutionException(job_id, "execute() not implemented for this executor")

    # --------------------------------------------------
    # Consumer handling
    # --------------------------------------------------
    def create_consumer(self):
        self.log.info(f"inside create_consumer - jobName {self.job_name}")

        job_config = self.get_job_config(self.job_name)
        self.queue_url = job_config["queue"]

        self.consumer_running = True
        self.log.info(f"Listening on queue {self.queue_url}")

        while self.consumer_running:
            try:
                response = self.sqs_client.receive_message(
                    QueueUrl=self.queue_url,
                    MaxNumberOfMessages=1,
                    WaitTimeSeconds=10
                )

                messages = response.get("Messages", [])

                for message in messages:
                    self._handle_message(message)

            except Exception as ex:
                self.log.warning(f"SQS poll error (will retry): {ex}")
                time.sleep(2)

            time.sleep(0.1)

    def close_consumer(self):
        self.log.info(f"inside close_consumer {self.job_name or ''}")
        self.consumer_running = False

    # --------------------------------------------------
    # Internal message handling
    # --------------------------------------------------
    def _handle_message(self, message: dict):
        job_id = None  # IMPORTANT: prevents UnboundLocalError

        try:
            raw_body = message["Body"]

            # Try JSON first (payload case)
            try:
                body = json.loads(raw_body)
                job_id = body.get("jobId") or raw_body
            except json.JSONDecodeError:
                # Plain jobId case
                job_id = raw_body.strip()

            self.add_executed_by(job_id)
            self.execute(job_id)
            self.complete(job_id)

            self.sqs_client.delete_message(
                QueueUrl=self.queue_url,
                ReceiptHandle=message["ReceiptHandle"]
            )

        except Exception as ex:
            self.log.error(f"Error processing message: {ex}", exc_info=True)

            if job_id:
                if not self.retry(job_id, str(ex)):
                    self.log.error(f"Retries exhausted for jobId {job_id}")
            else:
                self.log.error("Job ID could not be determined; message not retried")

    # --------------------------------------------------
    # Job helpers
    # --------------------------------------------------
    def complete(self, job_id: str):
        if not is_job_id(job_id):
            return

        job = self.job_repository.find_by_id(job_id)
        if not job:
            raise Exception(f"Job with jobId {job_id} not found")

        job["isDone"] = True
        job["updatedAt"] = datetime.utcnow()
        self.job_repository.save(job)

    def add_executed_by(self, job_id: str):
        try:
            if not is_job_id(job_id):
                return

            job = self.job_repository.find_by_id(job_id)
            if not job:
                raise Exception(f"Job with jobId {job_id} not found")

            host = socket.gethostbyname(socket.gethostname())
            job["executedBy"] = f"{host}:{self.server_port}"
            self.job_repository.save(job)

        except Exception as ex:
            self.log.info(f"Error in add_executed_by {job_id} {ex}")

    def retry(self, job_id: str, error: str) -> bool:
        self.log.info(f"inside retry jobId: {job_id}")

        job = self.job_repository.find_by_id(job_id)
        if not job:
            raise Exception(f"job with id : {job_id} not found")

        job_config_name = job.get("jobConfiguration")
        if not job_config_name:
            self.log.error(f"jobConfiguration missing for jobId {job_id}")
            return False

        job_config = self.get_job_config(job_config_name)

        job["errorMessage"] = (job.get("errorMessage") or "") + f"<<{error}>>\n"

        retry_count = job.get("retryCount", 0)
        max_retry = job_config.get("retryCount", 0)

        if retry_count < max_retry:
            job["retryCount"] = retry_count + 1
            self.job_repository.save(job)
            return True

        return False

    def get_job_config(self, executor_name: str):
        config = self.job_configuration_repository.find_by_executor_name(executor_name)
        if not config:
            raise Exception(f"job config not found {executor_name}")
        return config

    def get_payload(self, job_id: str):
        job = self.job_repository.find_by_id(job_id)
        if not job:
            raise Exception(f"Job not found for jobId={job_id}")

        payload = job.get("payload")
        if not payload:
            raise Exception(f"Payload missing for jobId={job_id}")

        return json.loads(payload)
