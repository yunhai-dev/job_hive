import pickle
from typing import TYPE_CHECKING, Any, Optional, List

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    Each job's output becomes the next job's input.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs = list(args)
        self._locked = False
        self._initial_args: tuple = ()
        self._initial_kwargs: dict = {}

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        self._jobs.append(delay_job)

    @property
    def jobs(self) -> List['Job']:
        return self._jobs

    @property
    def lock(self) -> bool:
        return self._locked

    @property
    def initial_args(self) -> tuple:
        """Returns the initial args for the first job."""
        return self._initial_args

    @property
    def initial_kwargs(self) -> dict:
        """Returns the initial kwargs for the first job."""
        return self._initial_kwargs

    def set_initial_input(self, *args, **kwargs):
        """
        Sets the initial input for the first job in the pipeline.
        This should be called before committing the pipeline.
        """
        self._initial_args = args
        self._initial_kwargs = kwargs

    def serialize_jobs(self) -> bytes:
        """
        Serialize all jobs in the pipeline to bytes.
        """
        jobs_data = []
        for job in self._jobs:
            jobs_data.append({
                'job_id': job.job_id,
                'func': job.func,
                'args': job._args,
                'kwargs': job._kwargs,
            })
        return pickle.dumps(jobs_data)

    @staticmethod
    def deserialize_jobs(data: bytes) -> List[dict]:
        """
        Deserialize jobs data from bytes.
        """
        return pickle.loads(data)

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
        return f"Pipeline(jobs={self._jobs})"
