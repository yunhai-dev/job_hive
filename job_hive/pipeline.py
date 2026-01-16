import uuid
from typing import TYPE_CHECKING, List, Any, Tuple, Callable

if TYPE_CHECKING:
    from job_hive import Job
    from job_hive import HiveWork


class PipelineExecutionError(Exception):
    """Exception raised when pipeline execution fails"""
    pass


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially on distributed workers.
    The output of each job is passed as input to the next job.
    
    Jobs are executed on worker nodes, and the pipeline coordinator (PipelineManager)
    runs as a special job that coordinates the execution flow.
    """

    def __init__(self, *args: Tuple[Callable, tuple, dict]) -> None:
        """
        Initialize a pipeline with task definitions.
        
        Args:
            *args: Tuples of (function, args, kwargs) for each task
                   Or use the task() decorator to add tasks
        """
        self._tasks: List[Tuple[str, tuple, dict]] = []  # (func_path, args, kwargs)
        self._locked = False
        self._pipeline_id = str(uuid.uuid4())
        self._initial_args: Tuple[Any, ...] = ()
        self._initial_kwargs: dict[str, Any] = {}
        
        # Add tasks provided in constructor
        for task_def in args:
            if isinstance(task_def, tuple) and len(task_def) == 3:
                func, task_args, task_kwargs = task_def
                self._add_task(func, task_args, task_kwargs)

    def _add_task(self, func: Callable, args: tuple, kwargs: dict):
        """Add a task to the pipeline with its function path."""
        if self._locked:
            raise RuntimeError("Cannot add tasks after pipeline is committed")
        
        import inspect
        if inspect.isfunction(func) or inspect.isbuiltin(func):
            func_path = '{0}.{1}'.format(func.__module__, func.__qualname__)
        elif isinstance(func, str):
            func_path = func
        else:
            raise TypeError('Expected a callable or a string, but got: {0}'.format(type(func)))
        
        self._tasks.append((func_path, args, kwargs))

    def task(self, func: Callable = None, *decorator_args, **decorator_kwargs):
        """
        Decorator to add a task to the pipeline.
        
        Usage:
            pipeline = Pipeline()
            
            @pipeline.task
            def step1(x):
                return x + 1
            
            @pipeline.task
            def step2(x):
                return x * 2
        """
        def decorator(f):
            self._add_task(f, decorator_args, decorator_kwargs)
            return f
        
        if func is None:
            return decorator
        return decorator(func)

    @property
    def tasks(self):
        """Get the list of tasks in the pipeline"""
        return self._tasks

    @property
    def lock(self):
        """Check if the pipeline is locked (committed)"""
        return self._locked

    @property
    def pipeline_id(self):
        """Get the pipeline ID"""
        return self._pipeline_id

    def set_initial_args(self, *args, **kwargs):
        """
        Set initial arguments for the first task in the pipeline.
        This will be called by commit_pipeline.
        """
        if self._locked:
            raise RuntimeError("Cannot set initial args after commit")
        self._initial_args = args
        self._initial_kwargs = kwargs

    def create_manager_job(self) -> 'Job':
        """
        Create a special manager job that coordinates pipeline execution.
        This job will run on a worker and coordinate the sequential execution.
        """
        if not self._tasks:
            raise ValueError("Pipeline cannot be empty")

        from job_hive.job import Job
        return Job(pipeline_manager, self._tasks, self._initial_args, self._initial_kwargs)

    def __enter__(self):
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self):
        return len(self._tasks)

    def __repr__(self):
        return f"Pipeline(tasks={len(self._tasks)}, id={self._pipeline_id})"


def pipeline_manager(tasks: List[Tuple[str, tuple, dict]],
                     initial_args: tuple,
                     initial_kwargs: dict) -> Any:
    """
    Coordinate the execution of a pipeline on distributed workers.
    
    This function runs as a special job on a worker node. It:
    1. Submits tasks sequentially to the queue
    2. Waits for each task to complete
    3. Passes the result to the next task
    4. Returns the final task's result
    
    Args:
        tasks: List of (func_path, static_args, static_kwargs) tuples
        initial_args: Initial arguments for the first task
        initial_kwargs: Initial keyword arguments for the first task
        
    Returns:
        The result of the final task in the pipeline
        
    Raises:
        PipelineExecutionError: If any task fails
    """
    from job_hive.queue import RedisQueue
    from job_hive.job import Job
    from job_hive.core import Status
    import time
    
    # Get Redis connection (worker should have this configured)
    # For now, we'll use the default queue
    queue = RedisQueue()
    
    result: Any = None
    
    for i, (func_path, static_args, static_kwargs) in enumerate(tasks):
        try:
            # Prepare arguments for this task
            if i == 0:
                # First task uses initial arguments
                task_args = initial_args
                task_kwargs = initial_kwargs.copy()
            else:
                # Subsequent tasks use previous result
                if isinstance(result, tuple):
                    # Unpack tuple as multiple arguments
                    task_args = result
                    task_kwargs = {}
                elif isinstance(result, dict):
                    # Pass dict as keyword arguments
                    task_args = ()
                    task_kwargs = result
                else:
                    # Pass as single positional argument
                    task_args = (result,)
                    task_kwargs = {}
            
            # Merge with static arguments (if any)
            task_args = task_args + static_args
            task_kwargs.update(static_kwargs)
            
            # Create and submit job
            job = Job(func_path, *task_args, **task_kwargs)
            queue.enqueue(job)
            
            # Wait for job to complete
            while True:
                job_status = queue.get_job(job.job_id)
                if job_status is None:
                    raise PipelineExecutionError(
                        f"Pipeline task {i} ({func_path}) lost: job {job.job_id} not found"
                    )
                
                if job_status.status == Status.SUCCESS:
                    result = job_status.result
                    break
                elif job_status.status == Status.FAILURE:
                    raise PipelineExecutionError(
                        f"Pipeline task {i} ({func_path}) failed: {job_status.error}"
                    )
                
                time.sleep(1)  # Wait and retry
                
        except PipelineExecutionError:
            raise
        except Exception as e:
            raise PipelineExecutionError(
                f"Failed to execute pipeline task {i} ({func_path}): {e}"
            ) from e
    
    return result
