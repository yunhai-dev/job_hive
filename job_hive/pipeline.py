from typing import TYPE_CHECKING, Any, Optional, List, Tuple, Dict, Callable
import uuid
import traceback

if TYPE_CHECKING:
    from job_hive import Job


class PipelineExecutionError(Exception):
    """Exception raised when a pipeline execution fails."""
    
    def __init__(self, message: str, failed_task_index: int, original_exception: Exception = None):
        super().__init__(message)
        self.failed_task_index = failed_task_index
        self.original_exception = original_exception
        self.traceback_str = traceback.format_exc() if original_exception else None


def _execute_pipeline(
    job_specs: List[Tuple[str, tuple, dict]],
    initial_args: tuple,
    initial_kwargs: dict
) -> Any:
    """
    Internal function to execute a pipeline of jobs sequentially.
    job_specs is a list of tuples (func_path, args, kwargs)
    
    Args:
        job_specs: List of (func_path, args, kwargs) tuples
        initial_args: Initial positional arguments for the first task
        initial_kwargs: Initial keyword arguments for the first task
        
    Returns:
        Result of the last task in the pipeline
        
    Raises:
        PipelineExecutionError: If any task in the pipeline fails
    """
    from job_hive.utils import import_attribute
    
    result = None
    
    for i, (func_path, _, _) in enumerate(job_specs):
        try:
            func = import_attribute(func_path)
            if hasattr(func, '__wrapped__'):
                func = func.__wrapped__
            
            if i == 0:
                result = func(*initial_args, **initial_kwargs)
            else:
                result = _invoke_function_with_result(func, result)
                
        except Exception as e:
            raise PipelineExecutionError(
                message=f"Pipeline failed at task {i + 1}/{len(job_specs)}: {str(e)}",
                failed_task_index=i,
                original_exception=e
            ) from e
    
    return result


def _invoke_function_with_result(func: Callable, result: Any) -> Any:
    """
    Invokes a function with the previous task's result.
    
    Smart parameter handling:
    - If result is a tuple: pass as *args
    - If result is a dict: pass as **kwargs
    - Otherwise: pass as a single positional argument
    
    Args:
        func: The function to invoke
        result: The result from the previous task
        
    Returns:
        The result of invoking func
    """
    import inspect
    
    sig = inspect.signature(func)
    params = list(sig.parameters.values())
    
    # Special handling for functions that accept *args or **kwargs
    has_var_args = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in params)
    has_var_kwargs = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params)
    required_params = [p for p in params if p.default == inspect.Parameter.empty]
    
    # Case 1: Result is a tuple and function can accept multiple args
    if isinstance(result, tuple):
        if has_var_args or len(required_params) <= len(result):
            return func(*result)
    
    # Case 2: Result is a dict and function can accept keyword args
    if isinstance(result, dict):
        if has_var_kwargs or all(key in result for p in required_params for key in [p.name]):
            return func(**result)
    
    # Case 3: Default - pass as single argument
    # Check if function expects exactly one parameter
    if len(required_params) == 1 or (len(params) == 1 and not has_var_args and not has_var_kwargs):
        return func(result)
    
    # If we get here, try to pass as single argument anyway (fallback)
    return func(result)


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
