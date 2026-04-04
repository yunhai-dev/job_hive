from typing import TYPE_CHECKING, Any, Optional, List, Tuple, Dict
import uuid

if TYPE_CHECKING:
    from job_hive import Job


def _execute_pipeline(job_specs: List[Tuple[str, tuple, dict]], initial_args: tuple, initial_kwargs: dict):
    """
    Internal function to execute a pipeline of jobs sequentially.
    job_specs is a list of tuples (func_path, args, kwargs)
    """
    from job_hive.utils import import_attribute
    
    result = None
    
    for i, (func_path, _, _) in enumerate(job_specs):
        func = import_attribute(func_path)
        if hasattr(func, '__wrapped__'):
            func = func.__wrapped__
        
        if i == 0:
            result = func(*initial_args, **initial_kwargs)
        else:
            if isinstance(result, tuple):
                result = func(*result)
            elif isinstance(result, dict):
                result = func(**result)
            else:
                result = func(result)
    
    return result


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    Jobs in a pipeline execute sequentially, with each job's output
    being passed as input to the next job.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs = list(args)
        self._locked = False
        self._initial_args = ()
        self._initial_kwargs = {}
        self._pipeline_id: Optional[str] = None

    def add_task(self, job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        self._jobs.append(job)

    def set_initial_input(self, *args, **kwargs):
        """
        Sets the initial input for the first job in the pipeline.
        """
        self._initial_args = args
        self._initial_kwargs = kwargs

    @property
    def jobs(self):
        return self._jobs

    @property
    def lock(self):
        return self._locked

    @property
    def initial_args(self):
        return self._initial_args

    @property
    def initial_kwargs(self):
        return self._initial_kwargs

    def get_job_specs(self) -> List[Tuple[str, tuple, dict]]:
        """
        Returns job specifications as a list of (func_path, args, kwargs) tuples.
        """
        return [(job.func, job._args, job._kwargs) for job in self._jobs]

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
