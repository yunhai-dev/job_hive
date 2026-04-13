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
    def lock(self):
        return self._locked

    @property
    def initial_args(self) -> Optional[tuple]:
        return self._initial_args

    @property
    def initial_kwargs(self) -> Optional[dict]:
        return self._initial_kwargs

    def set_initial_params(self, *args, **kwargs):
        """
        Sets the initial parameters for the first job in the pipeline.
        """
        self._initial_args = args
        self._initial_kwargs = kwargs

    def _update_job_params(self, job: 'Job', *args, **kwargs):
        """
        Update job's arguments for execution.
        """
        job._args = args
        job._kwargs = kwargs

    def execute(self, *args, **kwargs) -> Any:
        """
        Execute all jobs in the pipeline sequentially.
        The output of each job becomes the input of the next job.
        Returns the result of the last job.
        """
        if not self._jobs:
            return None

        result = None
        for i, job in enumerate(self._jobs):
            if i == 0:
                self._update_job_params(job, *args, **kwargs)
            else:
                if isinstance(result, tuple):
                    self._update_job_params(job, *result)
                else:
                    self._update_job_params(job, result)
            result = job()
        return result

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
