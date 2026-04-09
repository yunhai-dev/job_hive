from typing import TYPE_CHECKING, Any, Optional
import uuid

from job_hive.core import Status
from job_hive.utils import get_now

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    Each job's output is passed as input to the next job.
    """

    def __init__(self, *args: 'Job') -> None:
        if not args:
            raise ValueError("Pipeline must contain at least one job")
        self._jobs = list(args)
        self._locked = False
        self.pipeline_id = str(uuid.uuid4())
        self._initial_args = None
        self._initial_kwargs = None
        self._result = None
        self._status = Status.PENDING
        self._current_index = 0

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        if self._locked:
            raise RuntimeError("Cannot add tasks to a locked pipeline")
        self._jobs.append(delay_job)

    @property
    def jobs(self):
        return self._jobs

    @property
    def first_job(self) -> 'Job':
        """Get the first job in the pipeline"""
        return self._jobs[0]

    @property
    def last_job(self) -> 'Job':
        """Get the last job in the pipeline"""
        return self._jobs[-1]

    @property
    def lock(self):
        return self._locked

    @property
    def status(self) -> Status:
        return self._status

    @property
    def result(self) -> Any:
        return self._result

    def set_initial_input(self, *args, **kwargs):
        """Set the initial input for the first job"""
        self._initial_args = args
        self._initial_kwargs = kwargs or {}

    def get_next_job(self) -> Optional['Job']:
        """
        Get the next job to execute in the pipeline.
        Returns None if all jobs are completed.
        """
        if self._current_index >= len(self._jobs):
            return None
        return self._jobs[self._current_index]

    def mark_job_completed(self, result: Any):
        """
        Mark the current job as completed and pass result to next job.
        """
        if self._current_index < len(self._jobs):
            current_job = self._jobs[self._current_index]
            # Store result in the job's query
            current_job.query["result"] = result
            current_job.query["status"] = Status.SUCCESS.value
            
            self._current_index += 1
            
            # If there are more jobs, set the result as the next job's input
            if self._current_index < len(self._jobs):
                next_job = self._jobs[self._current_index]
                # Convert result to args for next job
                if isinstance(result, (list, tuple)):
                    next_job._args = result
                else:
                    next_job._args = (result,)
            else:
                # Pipeline completed
                self._result = result
                self._status = Status.SUCCESS

    def mark_job_failed(self, error: str):
        """Mark the current job as failed"""
        if self._current_index < len(self._jobs):
            current_job = self._jobs[self._current_index]
            current_job.query["error"] = error
            current_job.query["status"] = Status.FAILURE.value
            self._status = Status.FAILURE

    def is_completed(self) -> bool:
        """Check if all jobs in the pipeline are completed"""
        return self._current_index >= len(self._jobs)

    def is_failed(self) -> bool:
        """Check if the pipeline has failed"""
        return self._status == Status.FAILURE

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
        return f"Pipeline(jobs={self._jobs}, pipeline_id={self.pipeline_id})"