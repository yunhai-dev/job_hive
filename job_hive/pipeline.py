from typing import TYPE_CHECKING, Any, Optional, List

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    Each job's output becomes the next job's input.
    """

    def __init__(self, *jobs: 'Job') -> None:
        self._jobs: List['Job'] = list(jobs)  #类型注释清楚
        self._locked = False
        self._initial_args: tuple = ()
        self._initial_kwargs: dict = {}
        self._current_index = 0

    def add_task(self, job: 'Job'):  #参数清晰，但缺少返回值
        """
        Adds a job to the pipeline.
        """
        if self._locked:
            raise RuntimeError("Cannot add task to a locked pipeline")
        self._jobs.append(job)

    def set_initial_params(self, *args, **kwargs):
        """
        Sets the initial parameters for the first job in the pipeline.
        """
        self._initial_args = args
        self._initial_kwargs = kwargs

    def prepare_first_job(self) -> Optional['Job']:
        """
        Prepares and returns the first job with initial parameters.
        This is the only job that should be enqueued initially.
        """
        if not self._jobs:
            return None
        
        first_job = self._jobs[0]
        # Set initial parameters for the first job
        if self._initial_args or self._initial_kwargs:
            first_job._args = self._initial_args
            first_job._kwargs = self._initial_kwargs
        
        # Mark job as part of pipeline with its index
        first_job.query['pipeline_id'] = id(self)
        first_job.query['pipeline_index'] = 0
        first_job.query['pipeline_total'] = len(self._jobs)
        
        return first_job

    def get_next_job(self, current_index: int, previous_result: Any) -> Optional['Job']:
        """
        Gets the next job in the pipeline, setting the previous result as its input.
        
        Args:
            current_index: The index of the job that just completed
            previous_result: The result from the job that just completed
            
        Returns:
            The next job with its arguments set to the previous result, or None if pipeline is complete
        """
        next_index = current_index + 1
        if next_index >= len(self._jobs):
            return None
        
        next_job = self._jobs[next_index]
        # Set the previous result as the input for the next job
        # The result is passed as the first positional argument
        next_job._args = (previous_result,)  #直接覆盖了参数，应该合并或更新
        next_job._kwargs = {}  #直接置空了参数
        
        # Mark job as part of pipeline
        next_job.query['pipeline_id'] = id(self)   #无法跨进程 对于分布式不友好 
        next_job.query['pipeline_index'] = next_index
        next_job.query['pipeline_total'] = len(self._jobs)
        
        return next_job

    def is_pipeline_job(self, job: 'Job') -> bool:
        """
        Checks if a job belongs to this pipeline.
        """
        return job.query.get('pipeline_id') == id(self)

    def get_pipeline_index(self, job: 'Job') -> Optional[int]:
        """
        Gets the pipeline index of a job.
        """
        return job.query.get('pipeline_index')

    @property
    def jobs(self) -> List['Job']:
        return self._jobs

    @property
    def first_job(self) -> Optional['Job']:
        """Returns the first job in the pipeline."""
        return self._jobs[0] if self._jobs else None

    @property
    def last_job(self) -> Optional['Job']:
        """Returns the last job in the pipeline."""
        return self._jobs[-1] if self._jobs else None

    @property
    def lock(self) -> bool:
        return self._locked

    def __enter__(self):
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self) -> int:
        return len(self._jobs)

    def __repr__(self):
        return f"Pipeline(jobs={self._jobs})"
