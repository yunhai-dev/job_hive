import uuid
import time
from typing import TYPE_CHECKING, List, Optional

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    Each job's result is passed as input to the next job.
    """

    def __init__(self, *args: 'Job') -> None:
        self.pipeline_id = str(uuid.uuid4())
        self._jobs: List['Job'] = list(args)
        self._locked = False

    def add_task(self, job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        self._jobs.append(job)

    def execute(self, work: 'HiveWork', *args, **kwargs):
        """
        Execute the pipeline jobs sequentially.
        The result of each job is passed as input to the next job.
        Waits for each job to complete before submitting the next one.
        """
        if not self._jobs:
            return None

        current_args = args
        current_kwargs = kwargs

        for i, job in enumerate(self._jobs):
            if i == 0:
                job_id = work.push(job.func, *current_args, **current_kwargs)
            else:
                job_id = work.push(job.func, current_args[0] if current_args else None)
            
            result_job = work.wait(job_id)
            
            if result_job is None:
                raise RuntimeError(f"Job {job_id} not found")
            
            if result_job.status.value == 'failure':
                raise RuntimeError(f"Job {job_id} failed: {result_job.error}")
            
            current_args = (result_job.result,)
            current_kwargs = {}

        return current_args[0] if current_args else None

    @property
    def jobs(self) -> List['Job']:
        return self._jobs

    @property
    def lock(self) -> bool:
        return self._locked

    def __enter__(self):
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self) -> int:
        return len(self._jobs)

    def __repr__(self) -> str:
        return f"Pipeline(pipeline_id={self.pipeline_id}, jobs={self._jobs})"
