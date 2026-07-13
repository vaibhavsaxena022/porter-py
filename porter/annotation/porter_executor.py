from typing import Dict, Type, List

# Global registry (like Spring ApplicationContext)
PORTER_EXECUTOR_REGISTRY: Dict[str, Type] = {}

def PorterExecutor(job: str):
    """
    Decorator to register a class as a Porter Executor for a given job.
    """
    def decorator(cls):
        PORTER_EXECUTOR_REGISTRY[job] = cls
        cls._porter_job = job  # metadata (optional)
        return cls
    return decorator

def get_all_executor_classes():
    return list(PORTER_EXECUTOR_REGISTRY.values())