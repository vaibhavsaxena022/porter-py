import os
import boto3
from botocore.config import Config

class SqsClientConfiguration:
    def __init__(self):
        self.max_connections = int(
            os.getenv("AWS_SQS_MAX_CONNECTIONS", "100")
        )
        self.waiting_timeout = int(
            os.getenv("AWS_SQS_WAITING_TIMEOUT", "2000")
        )

        self._client = None

    @property
    def client(self):
        """
        Lazily create and cache SQS client
        """
        if not self._client:
            self._client = boto3.client(
                "sqs",
                config=Config(
                    max_pool_connections=self.max_connections,
                    connect_timeout=self.waiting_timeout // 1000,
                    read_timeout=20,
                    retries={"max_attempts": 10},
                ),
            )
        return self._client
