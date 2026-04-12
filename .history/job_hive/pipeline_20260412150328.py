import uuid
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
        self._initial_args: Optional[tuple] = None
        self._initial_kwargs: Optional[dict] = None
        self._pipeline_id = str(uuid.uuid4())

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        self._jobs.append(delay_job)

    @property
    def jobs(self):
        return self._jobs

    @property
    def pipeline_id(self) -> str:
        """Returns the unique pipeline ID."""
        return self._pipeline_id

    @property
    def first_job(self) -> Optional['Job']:
        """Returns the first job in the pipeline."""
        if self._jobs:
            return self._jobs[0]
        return None

    @property
    def last_job(self) -> Optional['Job']:
        """Returns the last job in the pipeline."""
        if self._jobs:
            return self._jobs[-1]
        return None

    @property
    def lock(self):
        return self._locked

    def set_initial_args(self, *args, **kwargs):
        """
        Sets the initial arguments for the first job in the pipeline.
        """
        self._initial_args = args
        self._initial_kwargs = kwargs or {}

    def get_job_index(self, job_id: str) -> int:
        """Returns the index of a job in the pipeline."""
        for i, job in enumerate(self._jobs):
            if job.job_id == job_id:
                return i
        return -1

    def get_next_job(self, current_job_id: str) -> Optional['Job']:
        """Returns the next job in the pipeline after the given job."""
        current_index = self.get_job_index(current_job_id)
        if current_index >= 0 and current_index < len(self._jobs) - 1:
            return self._jobs[current_index + 1]
        return None

    def is_first_job(self, job_id: str) -> bool:
        """Checks if the given job is the first job in the pipeline."""
        if self._jobs:
            return self._jobs[0].job_id == job_id
        return False

    def is_last_job(self, job_id: str) -> bool:
        """Checks if the given job is the last job in the pipeline."""
        if self._jobs:
            return self._jobs[-1].job_id == job_id
        return False

    def get_job_input(self, job_index: int, previous_result: Any = None) -> tuple:
        """
        Gets the input arguments for a job at the given index.
        For the first job, returns the initial args.
        For subsequent jobs, returns the previous job's result.
        """
        if job_index == 0:
            return self._initial_args or (), self._initial_kwargs or {}
        else:
            # Previous result becomes the first argument for the next job
            if previous_result is not None:
                return (previous_result,), {}
            return (), {}

    def to_dict(self) -> dict:
        """Serialize pipeline to dictionary for storage."""
        return {
            "pipeline_id": self._pipeline_id,
            "job_ids": [job.job_id for job in self._jobs],
            "initial_args": pickle.dumps(self._initial_args) if self._initial_args else b"",
            "initial_kwargs": pickle.dumps(self._initial_kwargs) if self._initial_kwargs else b"",
            "locked": self._locked
        }

    @staticmethod
    def from_dict(data: dict, jobs: List['Job']) -> 'Pipeline':
        """Deserialize pipeline from dictionary."""
        pipeline = Pipeline.__new__(Pipeline)
        pipeline._pipeline_id = data.get("pipeline_id", str(uuid.uuid4()))
        pipeline._jobs = jobs
        pipeline._locked = data.get("locked", False)
        initial_args = data.get("initial_args", b"")
        initial_kwargs = data.get("initial_kwargs", b"")
        pipeline._initial_args = pickle.loads(initial_args) if initial_args else None
        pipeline._initial_kwargs = pickle.loads(initial_kwargs) if initial_kwargs else None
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
        return f"Pipeline(pipeline_id={self._pipeline_id}, jobs={self._jobs})"
