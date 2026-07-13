from typing import List
from typing import Optional, Dict

from porter.repository.enum.job_status import JobStatus

class JobConfigFallbackRepository:
    def __init__(self, mongo_client):
        db = mongo_client.get_default_database()
        self.collection = db["job_fallback_config"]

    def find_by_id(self, id_: str) -> Optional[Dict]:
        return self.collection.find_one({
            "_id": id_,
            "isDelete": False
        })

    def save(self, job_config: dict):
        self.collection.replace_one(
            {"_id": job_config["_id"]},
            job_config,
            upsert=True
        )

    def find_by_job_status_order_by_created_at_desc(
        self,
        job_status: JobStatus
    ) -> List[dict]:
        return list(
            self.collection.find({
                "jobStatus": job_status,
                "isDelete": False
            }).sort("createdAt", -1)
        )

    def find_by_job_id_order_by_created_at_desc(
        self,
        job_id: str
    ) -> List[dict]:
        return list(
            self.collection.find({
                "jobId": job_id,
                "isDelete": False
            }).sort("createdAt", -1)
        )
