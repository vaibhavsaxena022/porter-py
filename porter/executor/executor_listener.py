import time
import uuid
import traceback
import logging

from porter.utils.constants import Constants
from porter.exception.rate_limit_exceeded_exception import RateLimitExceededException
from porter.exception.porter_execution_exception import PorterExecutionException
from porter.utils import mdc

class ExecutorListener:
    def __init__(self, base_executor, porter_service):
        self.base_executor = base_executor
        self.porter_service = porter_service
        self.log = logging.getLogger(self.__class__.__name__)

    def on_message(self, message: dict):
        """
        Entry point called by consumer loop
        """
        job_id = message.get("jobId")
        self.log.info(f"inside ExecutorListener jobId: {job_id}")
        self._process_message(job_id)

    def _process_message(self, job_id: str):
        try:
            token = uuid.uuid4().hex.upper()
            mdc.put(Constants.MDC_TOKEN_ID, token)

            try:
                self.log.info(f"processing jobId: {job_id}")

                start_time = time.time()
                self.base_executor.execute(job_id)
                execution_time = time.time()

                self.log.info(
                    f"finished executing job {job_id} in "
                    f"{int((execution_time - start_time) * 1000)} ms"
                )

                self.base_executor.complete(job_id)

                end_time = time.time()
                self.log.info(
                    f"Marking is_done true - job {job_id} in "
                    f"{int((end_time - execution_time) * 1000)} ms"
                )

            except PorterExecutionException as ex:
                self.retry(job_id=job_id, error_msg=ex.error)
                self.log.error(traceback.format_exc())

            except RateLimitExceededException:
                self.porter_service.log_job_status(
                    job_id,
                    Constants.RATE_LIMIT_ERROR,
                    False
                )
                self.log.error(f"Rate limit exceeded for the jobId: {job_id}")

            except Exception:
                self.log.error(traceback.format_exc())

            finally:
                self.base_executor.add_executed_by(job_id)
                mdc.remove(Constants.MDC_TOKEN_ID)

        except Exception:
            self.log.error(traceback.format_exc())

    def retry(self, job_id: str, error_msg: str):
        self.log.info(f"starting retry for jobId: {job_id}")

        can_retry = self.base_executor.retry(job_id=job_id, error=error_msg)

        if can_retry:
            try:
                start_time = time.time()
                self.base_executor.execute(job_id)
                execution_time = time.time()

                self.log.info(
                    f"finished executing retry job {job_id} in "
                    f"{int((execution_time - start_time) * 1000)} ms"
                )

                self.base_executor.complete(job_id)

                end_time = time.time()
                self.log.info(
                    f"Marking is_done true - job {job_id} in "
                    f"{int((end_time - execution_time) * 1000)} ms"
                )
                return

            except PorterExecutionException as ex:
                self.retry(job_id=job_id, error_msg=ex.error)
                self.log.error(
                    f"PORTER execution error: Job execution failed for jobId {job_id}\n"
                    f"{traceback.format_exc()}"
                )

            except Exception:
                self.log.error(
                    f"Error: Job execution failed for jobId {job_id}\n"
                    f"{traceback.format_exc()}"
                )
                raise

        self.log.error(f"Error: All retry attempts failed for jobId {job_id}")
        raise Exception(
            f"Failed in retry for jobId {job_id} where canRetry = {can_retry}"
        )
