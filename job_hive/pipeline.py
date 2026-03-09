from typing import TYPE_CHECKING, Any, Optional

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    The result of each job is passed as input to the next job.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs = list(args)
        self._locked = False
        self._results: list[Any] = []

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

    @property
    def results(self):
        return self._results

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
