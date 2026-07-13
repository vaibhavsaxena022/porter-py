import json
import uuid
import logging
from datetime import datetime

from porter.repository.enum.job_status import JobStatus
from porter.dto.job_config_fallback_dto import JobConfigFallbackDto

class PorterProducer:
    def __init__(
        self,
        sqs_client,
        job_configuration_repository,
        job_repository,
        job_config_fallback_repository
    ):
        self.sqs_client = sqs_client
        self.job_configuration_repository = job_configuration_repository
        self.job_repository = job_repository
        self.job_config_fallback_repo = job_config_fallback_repository

        self.log = logging.getLogger(self.__class__.__name__)

        # cache queue_url per queue name
        self.queue_url_cache: dict[str, str] = {}

    # --------------------------------------------------
    # Public APIs
    # --------------------------------------------------

    def send(
        self,
        job_name: str,
        payload,
        send_with_payload: bool = False,
        serialize_with_null: bool = False
    ) -> str:
        self.log.info(f"fetching the job configuration {job_name}")
        config = self.get_job_config(job_name)
        job_id = f"{config['id']}_{uuid.uuid4()}"

        try:
            return self._send_for_job_execution(
                job_id,
                job_name,
                payload,
                send_with_payload,
                serialize_with_null
            )
        except Exception as ex:
            self.log.error(f"Error creating the job: {ex}", exc_info=True)

            fallback_dto = JobConfigFallbackDto(
                job_id=job_id,
                executor_name=job_name,
                payload=payload,
                send_with_payload=send_with_payload,
                job_status=JobStatus.FALLBACK_REQUIRED
            )
            return self.save_job_for_fallback(fallback_dto)

    def send_for_fallback_job(
        self,
        job_name: str,
        payload,
        send_with_payload: bool = False,
        serialize_with_null: bool = False
    ):
        self.log.info(f"fetching the job configuration {job_name}")
        config = self.get_job_config(job_name)
        job_id = f"{config['id']}_{uuid.uuid4()}"

        self._send_for_job_execution(
            job_id,
            job_name,
            payload,
            send_with_payload,
            serialize_with_null
        )

    def send_to_queue(self, payload, queue_name: str):
        self.log.info(f"inside send_to_queue {queue_name}")

        queue_url = self._get_queue_url(queue_name)

        body = payload if isinstance(payload, str) else json.dumps(payload)

        self.sqs_client.send_message(
            QueueUrl=queue_url,
            MessageBody=body,
            MessageGroupId=str(uuid.uuid4())  # FIFO parity with JMSXGroupID
        )

    # --------------------------------------------------
    # Internal helpers
    # --------------------------------------------------

    def _send_for_job_execution(
        self,
        job_id: str,
        job_name: str,
        payload,
        send_with_payload: bool,
        serialize_with_null: bool
    ) -> str:
        job_config = self.get_job_config(job_name)
        queue_name = job_config["queue"]

        self.log.info(f"the queue name from the job configuration is {queue_name}")

        payload_json = (
            json.dumps(payload, default=str)
            if serialize_with_null
            else json.dumps(payload)
        )

        saved_job_id = self.save(
            executor_name=job_config["executorName"],
            payload=payload_json,
            job_id=job_id,
            send_with_payload=send_with_payload
        )

        message_body = payload_json if send_with_payload else saved_job_id

        self.sqs_client.send_message(
            QueueUrl=self._get_queue_url(queue_name),
            MessageBody=message_body,
            MessageGroupId=str(uuid.uuid4())
        )

        return saved_job_id

    def get_job_config(self, executor_name: str) -> dict:
        config = self.job_configuration_repository.find_by_executor_name(executor_name)
        if not config:
            raise Exception(f"job not found {executor_name}")
        return config

    def save(
        self,
        executor_name: str,
        payload: str,
        job_id: str,
        send_with_payload: bool
    ) -> str:
        self.log.info(f"inside log jobConfig : {executor_name}")

        job = {
            "_id": job_id,
            "jobId": job_id,
            "jobConfiguration": executor_name,
            "payload": payload,
            "sendWithPayload": send_with_payload,
            "retryCount": 0,
            "isDone": False,
            "errorMessage": "",
            "isDelete": False,
            "createdAt": datetime.utcnow(),
            "updatedAt": datetime.utcnow(),
        }

        self.job_repository.save(job)
        self.log.info(f"saving job id: {job_id}")
        return job_id

    def save_job_for_fallback(self, dto: JobConfigFallbackDto) -> str:
        self.log.info(f"inside log jobFallback save : {dto.executor_name}")

        config = self.get_job_config(dto.executor_name)
        job_fallback_id = f"{config['id']}_{uuid.uuid4()}_fallback"

        existing = self.job_config_fallback_repo.find_by_job_id_order_by_created_at_desc(
            dto.job_id
        )

        job_config = (
            existing[0]
            if existing
            else {
                "_id": job_fallback_id,
                "jobId": dto.job_id,
                "jobName": dto.executor_name,
                "payload": dto.payload,
                "sendWithPayload": dto.send_with_payload,
                "createdAt": datetime.utcnow(),
                "isDelete": False,
            }
        )

        job_config["jobStatus"] = dto.job_status
        job_config["updatedAt"] = datetime.utcnow()

        self.job_config_fallback_repo.save(job_config)
        self.log.info(f"saving job id: {job_config['_id']}")

        return job_config["_id"]

    def _get_queue_url(self, queue_name: str) -> str:
        if queue_name not in self.queue_url_cache:
            response = self.sqs_client.get_queue_url(QueueName=queue_name)
            self.queue_url_cache[queue_name] = response["QueueUrl"]
        return self.queue_url_cache[queue_name]
