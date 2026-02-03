import inspect
import json
import pickle
import uuid
from typing import Optional, Any

from job_hive.core import Status
from job_hive.utils import import_attribute, get_now


class Job:
    def __init__(self, func, *args, **kwargs):
        self.job_id = str(uuid.uuid4())
        self.func = self._get_func_path(func)
        self._args = args
        self.query = {
            "status": Status.PENDING.value,
            "created_at": get_now(),
        }
        self._kwargs = kwargs
        # Pipeline related metadata
        self._pipeline_id: Optional[str] = None
        self._pipeline_index: Optional[int] = None
        self._pipeline_total: Optional[int] = None
        self._is_pipeline_job: bool = False

    @staticmethod
    def _get_func_path(func):
        if inspect.isfunction(func) or inspect.isbuiltin(func):
            return '{0}.{1}'.format(func.__module__, func.__qualname__)
        elif isinstance(func, str):
            return func
        else:
            raise TypeError('Expected a callable or a string, but got: {0}'.format(func))

    @property
    def created_at(self) -> Optional[str]:
        return self.query.get("created_at", '')

    @property
    def ended_at(self) -> Optional[str]:
        return self.query.get("ended_at", '')

    @property
    def started_at(self) -> Optional[str]:
        return self.query.get("started_at", '')

    @property
    def status(self) -> Optional[Status]:
        return Status(self.query.get("status", Status.PENDING.value))

    @property
    def result(self) -> Any:
        return self.query.get("result", None)

    @property
    def error(self) -> Any:
        return self.query.get("error", None)

    @property
    def pipeline_id(self) -> Optional[str]:
        """Get the pipeline ID this job belongs to."""
        return self._pipeline_id

    @pipeline_id.setter
    def pipeline_id(self, value: Optional[str]):
        """Set the pipeline ID this job belongs to."""
        self._pipeline_id = value

    @property
    def pipeline_index(self) -> Optional[int]:
        """Get the index of this job in the pipeline."""
        return self._pipeline_index

    @pipeline_index.setter
    def pipeline_index(self, value: Optional[int]):
        """Set the index of this job in the pipeline."""
        self._pipeline_index = value

    @property
    def pipeline_total(self) -> Optional[int]:
        """Get the total number of jobs in the pipeline."""
        return self._pipeline_total

    @pipeline_total.setter
    def pipeline_total(self, value: Optional[int]):
        """Set the total number of jobs in the pipeline."""
        self._pipeline_total = value

    @property
    def is_pipeline_job(self) -> bool:
        """Check if this job is part of a pipeline."""
        return self._is_pipeline_job

    @is_pipeline_job.setter
    def is_pipeline_job(self, value: bool):
        """Set whether this job is part of a pipeline."""
        self._is_pipeline_job = value

    def set_pipeline_info(self, pipeline_id: str, index: int, total: int):
        """
        Set pipeline information for this job.

        Args:
            pipeline_id: Unique identifier for the pipeline
            index: Position of this job in the pipeline (0-based)
            total: Total number of jobs in the pipeline
        """
        self._pipeline_id = pipeline_id
        self._pipeline_index = index
        self._pipeline_total = total
        self._is_pipeline_job = True

    def dumps(self) -> dict:
        return {
            "job_id": self.job_id,
            "func": self.func,
            "args": self._dumps(self._args),
            "kwargs": self._dumps(self._kwargs),
            "created_at": self.created_at,
            "started_at": self.started_at,
            "ended_at": self.ended_at,
            "status": self.status,
            "result": self._dumps(self.result),
            "error": self._dumps(self.error),
            "pipeline_id": self._dumps(self._pipeline_id),
            "pipeline_index": self._dumps(self._pipeline_index),
            "pipeline_total": self._dumps(self._pipeline_total),
            "is_pipeline_job": self._dumps(self._is_pipeline_job),
        }

    @staticmethod
    def _loads(obj: dict) -> 'Job':
        job = Job(
            obj["func"],
            *obj["args"],
            **obj["kwargs"],
        )
        job.job_id = obj["job_id"]

        for key in ["created_at", "ended_at", "started_at", "status", "result", "error"]:
            job.query[key] = obj.get(key, '')

        # Load pipeline metadata
        job._pipeline_id = obj.get("pipeline_id")
        job._pipeline_index = obj.get("pipeline_index")
        job._pipeline_total = obj.get("pipeline_total")
        job._is_pipeline_job = obj.get("is_pipeline_job", False)
        return job

    @staticmethod
    def _dumps(obj: Any) -> bytes:
        return pickle.dumps(obj)

    @property
    def detail(self):
        return json.dumps({
            "job_id": self.job_id,
            "func": self.func.__name__,
            "args": str(self._args),
            "kwargs": str(self._kwargs),
            "created_at": self.created_at,
            "started_at": self.started_at,
            "ended_at": self.ended_at,
            "status": self.status.value,
            "result": self.result,
            "error": self.error,
        }, indent=4, ensure_ascii=False)

    def __call__(self, *args, **kwargs):
        func = import_attribute(self.func)
        if hasattr(func, '__wrapped__'):
            func = func.__wrapped__
        return func(*self._args, **self._kwargs)

    def __repr__(self):
        return f"[Job {self.job_id}]"