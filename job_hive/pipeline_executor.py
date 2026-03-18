"""
Pipeline executor function that runs a sequence of jobs,
passing the output of each job as input to the next.
"""
import pickle
from typing import Any, List, Dict

from job_hive.utils import import_attribute


def execute_pipeline_job(serialized_jobs: bytes, initial_args: bytes, initial_kwargs: bytes) -> Any:
    """
    Execute a pipeline of jobs sequentially.

    Args:
        serialized_jobs: Pickled list of job dictionaries containing 'func', 'args', 'kwargs'
        initial_args: Pickled tuple of initial arguments for the first job
        initial_kwargs: Pickled dict of initial keyword arguments for the first job

    Returns:
        The result of the last job in the pipeline
    """
    jobs: List[Dict] = pickle.loads(serialized_jobs)
    args = pickle.loads(initial_args)
    kwargs = pickle.loads(initial_kwargs)

    result = None

    for i, job_data in enumerate(jobs):
        func = import_attribute(job_data['func'])

        # Unwrap if it's a decorated function
        if hasattr(func, '__wrapped__'):
            func = func.__wrapped__

        # For the first job, use the initial input
        if i == 0:
            if args or kwargs:
                result = func(*args, **kwargs)
            else:
                result = func()
        else:
            # For subsequent jobs, use the previous result as input
            # If result is a tuple, unpack it as args
            if isinstance(result, tuple):
                result = func(*result)
            else:
                result = func(result)

    return result
