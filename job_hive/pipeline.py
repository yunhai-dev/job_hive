from typing import TYPE_CHECKING, Any, Optional
import uuid

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    Jobs will be executed in sequence, with the result of each job passed to the next.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs = list(args)
        self._locked = False
        self._pipeline_id = str(uuid.uuid4())
        self._initial_args: Optional[tuple] = None
        self._initial_kwargs: Optional[dict] = None

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        self._jobs.append(delay_job)

    def set_initial_params(self, *args, **kwargs):
        """
        Sets the initial parameters for the first job in the pipeline.
        """
        self._initial_args = args
        self._initial_kwargs = kwargs

    def get_initial_params(self):
        """
        Gets the initial parameters for the first job in the pipeline.
        """
        return self._initial_args, self._initial_kwargs

    @property
    def jobs(self):
        return self._jobs

    @property
    def pipeline_id(self):
        return self._pipeline_id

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
        return f"Pipeline(pipeline_id={self._pipeline_id}, jobs={len(self._jobs)})"
