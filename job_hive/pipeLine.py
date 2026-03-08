import uuid
from typing import TYPE_CHECKING, Optional, Any

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    Each job receives the result of the previous job as input.
    """

    def __init__(self, *args: 'Job') -> None:
        self.pipeline_id = str(uuid.uuid4())
        self._jobs = list(args)
        self._locked = False
        self._input_args = tuple()
        self._input_kwargs = dict()
        self._current_index = 0

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        self._jobs.append(delay_job)

    def set_input(self, *args, **kwargs):
        """
        Sets the input arguments for the first job in the pipeline.
        """
        self._input_args = args
        self._input_kwargs = kwargs

    @property
    def jobs(self):
        return self._jobs

    @property
    def lock(self):
        return self._locked

    @property
    def input_args(self):
        return self._input_args

    @property
    def input_kwargs(self):
        return self._input_kwargs

    @property
    def current_index(self):
        return self._current_index

    @property
    def current_job(self) -> Optional['Job']:
        """
        Returns the current job in the pipeline.
        """
        if 0 <= self._current_index < len(self._jobs):
            return self._jobs[self._current_index]
        return None

    @property
    def is_finished(self) -> bool:
        """
        Returns whether the pipeline has finished all jobs.
        """
        return self._current_index >= len(self._jobs)

    @property
    def first_job(self) -> Optional['Job']:
        """
        Returns the first job in the pipeline.
        """
        if self._jobs:
            return self._jobs[0]
        return None

    @property
    def last_job(self) -> Optional['Job']:
        """
        Returns the last job in the pipeline.
        """
        if self._jobs:
            return self._jobs[-1]
        return None

    def prepare_first_job(self):
        """
        Prepares the first job with the pipeline input arguments.
        """
        if self.first_job and (self._input_args or self._input_kwargs):
            self.first_job._args = self._input_args
            self.first_job._kwargs = self._input_kwargs

    def prepare_next_job(self, prev_result: Any) -> Optional['Job']:
        """
        Prepares the next job with the result from the previous job.
        Returns the next job if available, None otherwise.
        """
        next_index = self._current_index + 1
        if next_index >= len(self._jobs):
            return None

        next_job = self._jobs[next_index]
        
        if prev_result is not None:
            if isinstance(prev_result, tuple):
                next_job._args = prev_result
                next_job._kwargs = {}
            elif isinstance(prev_result, dict):
                next_job._args = tuple()
                next_job._kwargs = prev_result
            else:
                next_job._args = (prev_result,)
                next_job._kwargs = {}

        self._current_index = next_index
        return next_job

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
        return f"Pipeline(pipeline_id={self.pipeline_id}, jobs={self._jobs})"
