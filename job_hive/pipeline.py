# d:\work\rtdl\prj\job_hive\job_hive\pipeline.py
import pickle
from typing import TYPE_CHECKING, Any, Tuple

if TYPE_CHECKING:
    from job_hive import Job


def _execute_pipeline(job_funcs: list, args: tuple, kwargs: dict) -> Any:
    """
    Execute a pipeline of functions sequentially.
    The result of each function is passed as input to the next.
    """
    from job_hive.utils import import_attribute
    
    current_result = None
    
    for i, func_path in enumerate(job_funcs):
        func = import_attribute(func_path)
        if hasattr(func, '__wrapped__'):
            func = func.__wrapped__
        
        if i == 0:
            # First job uses the original args and kwargs
            current_result = func(*args, **kwargs)
        else:
            # Subsequent jobs use the result of previous job as input
            current_result = func(current_result)
    
    return current_result


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    Jobs are executed sequentially, with the result of each job
    being passed as the input to the next job.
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

    def get_job_funcs(self) -> list:
        """
        Get list of function paths for all jobs in pipeline.
        """
        return [job.func for job in self._jobs]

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