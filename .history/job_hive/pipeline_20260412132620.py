
import pickle
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from job_hive import Job


def pipeline_executor(jobs_data, *initial_args, **initial_kwargs):
    """
    Executor function that runs a pipeline of jobs in sequence,
    passing each job's result to the next job.
    """
    from job_hive.utils import import_attribute
    import pickle
    
    current_args = initial_args
    current_kwargs = initial_kwargs
    last_result = None
    
    for job_dict in jobs_data:
        func_path = job_dict["func"]
        args = pickle.loads(job_dict["args"]) if isinstance(job_dict["args"], bytes) else job_dict["args"]
        kwargs = pickle.loads(job_dict["kwargs"]) if isinstance(job_dict["kwargs"], bytes) else job_dict["kwargs"]
        
        func = import_attribute(func_path)
        if hasattr(func, '__wrapped__'):
            func = func.__wrapped__
        
        if args and kwargs:
            last_result = func(*current_args, **current_kwargs)
        elif args:
            last_result = func(*current_args)
        elif kwargs:
            last_result = func(**current_kwargs)
        else:
            last_result = func()
        
        current_args = (last_result,)
        current_kwargs = {}
    
    return last_result


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    Jobs are executed in order, and the result of each job
    is passed as the input to the next job.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs = list(args)
        self._locked = False
        self._initial_args = ()
        self._initial_kwargs = {}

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

    def set_initial_input(self, *args, **kwargs):
        """
        Sets the initial input for the first job in the pipeline.
        """
        self._initial_args = args
        self._initial_kwargs = kwargs

    def get_executor_args(self):
        """
        Returns the arguments needed for the pipeline executor.
        """
        jobs_data = [job.dumps() for job in self._jobs]
        return jobs_data, self._initial_args, self._initial_kwargs

