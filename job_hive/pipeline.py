from typing import TYPE_CHECKING, Any, Optional, List
import uuid

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially in a distributed manner.
    Each job's output becomes the next job's input.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs = list(args)
        self._locked = False
        self._pipeline_id = str(uuid.uuid4())
        self._current_index = 0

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
    def pipeline_id(self) -> str:
        return self._pipeline_id

    @property
    def current_index(self) -> int:
        return self._current_index

    def get_next_job(self) -> Optional['Job']:
        """
        Get the next job in the pipeline.
        Returns None if all jobs have been processed.
        """
        if self._current_index >= len(self._jobs):
            return None
        job = self._jobs[self._current_index]
        self._current_index += 1
        return job

    def is_complete(self) -> bool:
        """
        Check if all jobs in the pipeline have been processed.
        """
        return self._current_index >= len(self._jobs)

    def get_first_job(self) -> Optional['Job']:
        """
        Get the first job in the pipeline.
        """
        if not self._jobs:
            return None
        return self._jobs[0]

    def get_last_job(self) -> Optional['Job']:
        """
        Get the last job in the pipeline.
        """
        if not self._jobs:
            return None
        return self._jobs[-1]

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
        return f"Pipeline(jobs={self._jobs}, pipeline_id={self._pipeline_id})"
