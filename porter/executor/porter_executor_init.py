import os
import logging
import threading

from porter.annotation.porter_executor import get_all_executor_classes
from porter.container import build_porter_dependencies

class PorterExecutorInit:
    def __init__(self):
        self.instances_map: dict[str, object] = {}
        self.deps = build_porter_dependencies()

        self.porter_enabled = os.getenv("PORTER_ENABLED")
        self.porter_tag = os.getenv("PORTER_TAG")

        self.log = logging.getLogger(self.__class__.__name__)

    def start(self):
        if self.porter_enabled == "FALSE":
            self.log.info("PORTER is disabled")
            return

        for clazz in get_all_executor_classes():
            try:
                if not hasattr(clazz, "_porter_job"):
                    raise Exception(
                        f"The class {clazz.__name__} has no porter annotation"
                    )

                executor_name = clazz._porter_job

                # 🔥 Instantiate WITH dependencies
                handler = clazz(**self.deps)

                job_config = handler.get_job_config(executor_name)

                self.log.info(
                    f"job config : {job_config['executorName']} "
                    f"with tag {job_config.get('tag')}"
                )

                if job_config.get("tag"):
                    if self.porter_tag in job_config["tag"].split(","):
                        self._start_executor(handler, executor_name)
                else:
                    self._start_executor(handler, executor_name)

            except Exception as ex:
                self.log.warning(str(ex), exc_info=True)

        self.log.info(f"Registered executors: {list(self.instances_map.keys())}")

    def _start_executor(self, handler, executor_name: str):
        handler.job_name = executor_name
        thread = threading.Thread(target=handler.create_consumer, daemon=True)
        thread.start()
        self.instances_map[executor_name] = handler

    def exec(self, job: str, job_id: str):
        """
        Execute job manually
        """
        executor = self.instances_map.get(job)
        if not executor:
            raise Exception(f"No executor registered for job {job}")
        executor.execute(job_id)
