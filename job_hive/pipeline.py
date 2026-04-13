from typing import TYPE_CHECKING, Any
from job_hive.job import Job
from job_hive.utils import import_attribute

if TYPE_CHECKING:
    from job_hive import Job


def _pipeline_executor(job_func_paths: list, first_args: tuple, first_kwargs: dict) -> Any:
    """
    Executor function that runs jobs in sequence, passing output of one to the next.
    """
    result = None
    for i, func_path in enumerate(job_func_paths):
        func = import_attribute(func_path)
        if hasattr(func, '__wrapped__'):
            func = func.__wrapped__
        if i == 0:
            result = func(*first_args, **first_kwargs)
        else:
            result = func(result)
    return result


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive, where each job's output becomes the next job's input.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs = list(args)
        self._locked = False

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

    def create_executor_job(self, *args, **kwargs) -> 'Job':
        """
        Creates a single Job that executes all jobs in the pipeline.
        """
        job_func_paths = [job.func for job in self._jobs]
        return Job(_pipeline_executor, job_func_paths, args, kwargs)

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
