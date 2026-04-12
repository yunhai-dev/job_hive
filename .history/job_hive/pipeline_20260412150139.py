from typing import TYPE_CHECKING, Any, Optional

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

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        self._jobs.append(delay_job)

    @property
    def jobs(self):
        return self._jobs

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
