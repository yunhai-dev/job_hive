import uuid
from typing import TYPE_CHECKING, Any, Optional, List

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    Each job's output becomes the next job's input.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs: List['Job'] = list(args)
        self._locked = False
        self._pipeline_id = str(uuid.uuid4())
        self._setup_pipeline()

    def _setup_pipeline(self):
        """
        Setup the pipeline chain by linking jobs together.
        First job uses its original args, subsequent jobs receive previous result as first arg.
        """
        for i, job in enumerate(self._jobs):
            job.pipeline_id = self._pipeline_id
            # Mark subsequent jobs as pipeline tasks (receive previous result as first arg)
            if i > 0:
                job._is_pipeline_task = True
            # Link current job to the next job
            if i < len(self._jobs) - 1:
                job.next_job_id = self._jobs[i + 1].job_id
            else:
                job.next_job_id = None

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        if self._locked:
            raise RuntimeError("Cannot add task to a locked pipeline")

        # Update the last job's next_job_id to point to the new job
        if self._jobs:
            self._jobs[-1].next_job_id = delay_job.job_id

        delay_job.pipeline_id = self._pipeline_id
        delay_job.next_job_id = None
        self._jobs.append(delay_job)

    @property
    def jobs(self):
        return self._jobs

    @property
    def pipeline_id(self) -> str:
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
        return f"Pipeline(jobs={self._jobs})"
