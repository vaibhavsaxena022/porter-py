from typing import Optional, Dict

class JobConfigurationRepository:
    def __init__(self, mongo_client):
        db = mongo_client.get_default_database()
        self.collection = db["job_configuration"]

    def find_by_executor_name(self, executor_name: str) -> Optional[Dict]:
        doc = self.collection.find_one({
            "executorName": executor_name,
            "$or": [
                {"isDelete": False},
                {"isDelete": {"$exists": False}}
            ]
        })
        return doc

    def find_by_executor_class(self, executor_class: str) -> Optional[Dict]:
        return self.collection.find_one({
            "executorClass": executor_class,
            "isDelete": False
        })

    def find_by_executor_name_in(self, names: list[str]) -> list[dict]:
        return list(
            self.collection.find({
                "executorName": {"$in": names},
                "$or": [
                    {"isDelete": False},
                    {"isDelete": {"$exists": False}}
                ]
            })
        )
