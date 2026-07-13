import os
from pymongo import MongoClient

from porter.config.sqs_client_configuration import SqsClientConfiguration
from porter.repository.job_repository import JobRepository
from porter.repository.job_configuration_repository import JobConfigurationRepository
from porter.repository.job_config_fallback_repository import JobConfigFallbackRepository
from porter.service.porter_service import PorterService
from porter.porter_producer import PorterProducer

def build_porter_dependencies():
    # -------------------------
    # MongoDB (single client)
    # -------------------------
    mongo_uri = os.getenv("MONGO_PORTER_URI")
    if not mongo_uri:
        raise RuntimeError("MONGO_PORTER_URI is not set")

    mongo_client = MongoClient(mongo_uri)

    # -------------------------
    # Repositories
    # -------------------------
    job_repository = JobRepository(mongo_client)
    job_configuration_repository = JobConfigurationRepository(mongo_client)
    job_config_fallback_repository = JobConfigFallbackRepository(mongo_client)

    # -------------------------
    # SQS client
    # -------------------------
    sqs_config = SqsClientConfiguration()
    sqs_client = sqs_config.client

    # -------------------------
    # Services
    # -------------------------
    server_port = int(os.getenv("SERVER_PORT", "8000"))

    porter_service = PorterService(
        job_repository=job_repository,
        server_port=server_port,
    )

    porter_producer = PorterProducer(
        sqs_client=sqs_client,
        job_configuration_repository=job_configuration_repository,
        job_repository=job_repository,
        job_config_fallback_repository=job_config_fallback_repository,
    )

    # -------------------------
    # Return dependency map
    # -------------------------
    return {
        "sqs_client": sqs_client,
        "job_repository": job_repository,
        "job_configuration_repository": job_configuration_repository,
        "porter_service": porter_service,
        "porter_producer": porter_producer,
        "server_port": server_port,
    }
