import pickle
import uuid
from typing import TYPE_CHECKING, List, Any, Optional

from job_hive.core import Status
from job_hive.utils import get_now, import_attribute

if TYPE_CHECKING:
    from job_hive import Job


class PipelineJob:
    """
    Represents a pipeline job that executes multiple tasks sequentially,
    where the output of each task becomes the input of the next task.
    """

    def __init__(self, *jobs: 'Job'):
        if len(jobs) == 0:
            raise ValueError("Pipeline must contain at least one job")
        self._jobs = list(jobs)
        self._locked = False
        self.job_id = str(uuid.uuid4())
        self.query = {
            "status": Status.PENDING.value,
            "created_at": get_now(),
        }

    @property
    def jobs(self) -> List['Job']:
        return self._jobs

    @property
    def lock(self) -> bool:
        return self._locked

    def add_task(self, job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        if self._locked:
            raise RuntimeError("Cannot add task to a locked pipeline")
        self._jobs.append(job)

    def dumps(self) -> dict:
        """
        Serialize the pipeline job to a dictionary.
        """
        return {
            "job_id": self.job_id,
            "jobs": pickle.dumps([self._serialize_job(job) for job in self._jobs]),
            "created_at": self.query.get("created_at", ''),
            "started_at": self.query.get("started_at", ''),
            "ended_at": self.query.get("ended_at", ''),
            "status": self.query.get("status", Status.PENDING.value),
            "result": pickle.dumps(self.query.get("result", None)),
            "error": pickle.dumps(self.query.get("error", None)),
        }

    @staticmethod
    def _serialize_job(job: 'Job') -> dict:
        """Serialize a single job to a dictionary."""
        return {
            "job_id": job.job_id,
            "func": job.func,
            "args": job._args,
            "kwargs": job._kwargs,
        }

    @classmethod
    def _loads(cls, obj: dict) -> 'PipelineJob':
        """Deserialize a pipeline job from a dictionary."""
        from job_hive.job import Job

        jobs_data = obj["jobs"]
        if isinstance(jobs_data, bytes):
            jobs_data = pickle.loads(jobs_data)

        jobs = []
        for job_data in jobs_data:
            job = Job(job_data["func"], *job_data["args"], **job_data["kwargs"])
            job.job_id = job_data["job_id"]
            jobs.append(job)

        pipeline = cls(*jobs)
        pipeline.job_id = obj["job_id"]
        for key in ["created_at", "ended_at", "started_at", "status"]:
            pipeline.query[key] = obj.get(key, '')

        result = obj.get("result")
        if isinstance(result, bytes):
            result = pickle.loads(result)
        pipeline.query["result"] = result

        error = obj.get("error")
        if isinstance(error, bytes):
            error = pickle.loads(error)
        pipeline.query["error"] = error

        return pipeline

    def __enter__(self):
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self):
        return len(self._jobs)

    def __repr__(self):
        return f"PipelineJob(jobs={self._jobs})"

    def execute(self) -> Any:
        """
        Execute the pipeline sequentially.
        The output of each job becomes the input of the next job.
        Returns the final result.
        """
        result = None

        for i, job in enumerate(self._jobs):
            try:
                # First job uses its original args, subsequent jobs use previous result
                if i == 0:
                    result = job()
                else:
                    # Pass the previous result as arguments
                    func = import_attribute(job.func)
                    if hasattr(func, '__wrapped__'):
                        func = func.__wrapped__

                    if isinstance(result, tuple):
                        result = func(*result)
                    else:
                        result = func(result)
            except Exception as e:
                raise RuntimeError(f"Pipeline failed at job {i + 1} ({job.job_id}): {e}") from e

        return result


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    The output of each job becomes the input of the next job.
    """

    def __init__(self, *jobs: 'Job') -> None:
        self._pipeline_job = PipelineJob(*jobs)

    def add_task(self, job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        self._pipeline_job.add_task(job)

    @property
    def pipeline_job(self) -> PipelineJob:
        return self._pipeline_job

    @property
    def jobs(self) -> List['Job']:
        return self._pipeline_job.jobs

    def __enter__(self):
        # Enter the PipelineJob's context to lock it
        self._pipeline_job.__enter__()
        # Return self (Pipeline) so pipeline_commit can access pipeline_job property
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        return self._pipeline_job.__exit__(exc_type, exc_val, exc_tb)

    def __len__(self):
        return len(self._pipeline_job)

    def __repr__(self):
        return f"Pipeline(jobs={self._pipeline_job.jobs})"
