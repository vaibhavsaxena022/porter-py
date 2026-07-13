from datetime import datetime
from typing import Optional, Dict

class JobRepository:
    def __init__(self, mongo_client):
        db = mongo_client.get_default_database()
        self.collection = db["job"]

    def find_by_id(self, job_id: str) -> Optional[Dict]:
        return self.collection.find_one({"_id": job_id})

    def save(self, job: dict):
        job["updatedAt"] = datetime.utcnow()
        self.collection.replace_one(
            {"_id": job["_id"]},
            job,
            upsert=True
        )

    def find_jobs_by_created_at_between_and_error_message_and_is_done(
        self,
        start_time,
        end_time,
        error_message: str,
        is_done: bool
    ) -> list[dict]:
        return list(
            self.collection.find({
                "createdAt": {"$gte": start_time, "$lte": end_time},
                "errorMessage": error_message,
                "isDone": is_done
            })
        )
