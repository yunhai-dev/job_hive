import uuid
from typing import Any, Optional, Callable, Union

from job_hive.job import Job


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    Each job's output is passed as input to the next job in the pipeline.

    Jobs can be added in two ways:
    1. Directly pass Job instances created via delay_task decorator
    2. Pass callable functions that will be converted to Jobs
    """

    def __init__(self, *jobs: Union[Job, Callable]) -> None:
        """
        Initialize a pipeline with a sequence of jobs.

        Args:
            *jobs: Variable number of Job instances or callable functions
                   to be executed in order. The first job can have initial
                   arguments, subsequent jobs will receive previous job's output.
        """
        self._jobs: list[Job] = []
        self._locked = False
        self._pipeline_id = str(uuid.uuid4())

        for job in jobs:
            if isinstance(job, Job):
                self._jobs.append(job)
            elif callable(job):
                # If it's a callable (decorated function), create a Job with no args
                # The args will be set at execution time from previous job's result
                self._jobs.append(Job(job))
            else:
                raise TypeError(f"Expected Job or callable, got {type(job)}")

        self._setup_jobs()

    def add_task(self, job: Union[Job, Callable]):
        """
        Add a job to the end of the pipeline.

        Args:
            job: The Job instance or callable function to add
        """
        if isinstance(job, Job):
            job_obj = job
        elif callable(job):
            # If it's a callable, create a Job with no args
            job_obj = Job(job)
        else:
            raise TypeError(f"Expected Job or callable, got {type(job)}")

        job_obj.set_pipeline_info(self._pipeline_id, len(self._jobs), len(self._jobs) + 1)
        self._jobs.append(job_obj)
        # Update pipeline_total for all jobs
        for i, j in enumerate(self._jobs):
            j._pipeline_total = len(self._jobs)

    @property
    def jobs(self):
        """
        Get the list of jobs in the pipeline.

        Returns:
            List of Job instances
        """
        return self._jobs

    @property
    def first_job(self) -> Optional[Job]:
        """
        Get the first job in the pipeline.

        Returns:
            The first Job instance, or None if pipeline is empty
        """
        if self._jobs:
            return self._jobs[0]
        return None

    @property
    def last_job(self) -> Optional[Job]:
        """
        Get the last job in the pipeline.

        Returns:
            The last Job instance, or None if pipeline is empty
        """
        if self._jobs:
            return self._jobs[-1]
        return None

    @property
    def lock(self):
        """
        Check if the pipeline is locked (committed).

        Returns:
            True if pipeline is locked, False otherwise
        """
        return self._locked

    @property
    def pipeline_id(self) -> str:
        """
        Get the unique identifier for this pipeline.

        Returns:
            Pipeline ID string
        """
        return self._pipeline_id

    def _setup_jobs(self):
        """
        Setup pipeline information for all jobs in the pipeline.
        """
        total = len(self._jobs)
        for i, job in enumerate(self._jobs):
            job.set_pipeline_info(self._pipeline_id, i, total)

    def execute(self, initial_input: Any = None) -> Any:
        """
        Execute all jobs in the pipeline sequentially.
        The output of each job becomes the input of the next job.

        Args:
            initial_input: The initial input to pass to the first job

        Returns:
            The result of the last job in the pipeline
        """
        if not self._jobs:
            return None

        result = initial_input
        for job in self._jobs:
            # Update job's args with the result from previous job
            if result is not None:
                job._args = (result,)
            # Execute the job
            result = job()
        return result

    def __enter__(self):
        """
        Context manager entry.
        Raises RuntimeError if pipeline has already been committed.
        """
        if self._locked:
            raise RuntimeError("Pipeline cannot be reused after commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """
        Context manager exit.
        Locks the pipeline if no exception occurred.
        """
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self):
        """
        Get the number of jobs in the pipeline.

        Returns:
            Number of jobs
        """
        return len(self._jobs)

    def __repr__(self):
        """
        String representation of the pipeline.

        Returns:
            String representation
        """
        return f"Pipeline(jobs={self._jobs})"
