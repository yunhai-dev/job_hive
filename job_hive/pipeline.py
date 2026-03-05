import uuid
from typing import TYPE_CHECKING, Any, Dict

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    Jobs in the pipeline are executed in sequence, with the result of each job
    passed as the first argument to the next job.
    """

    def __init__(self, *args: 'Job') -> None:
        self.pipeline_id = str(uuid.uuid4())
        self._jobs = list(args)
        self._locked = False
        self._job_order = {job.job_id: i for i, job in enumerate(self._jobs)}

    def add_task(self, job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        if self._locked:
            raise RuntimeError("Pipeline cannot add tasks after being locked")
        self._jobs.append(job)
        self._job_order[job.job_id] = len(self._jobs) - 1

    @property
    def jobs(self):
        return self._jobs

    @property
    def lock(self):
        return self._locked

    @property
    def job_order(self) -> Dict[str, int]:
        return self._job_order

    def get_next_job(self, job_id: str) -> 'Job':
        """
        Gets the next job in the pipeline after the given job.
        """
        if job_id not in self._job_order:
            return None
        current_index = self._job_order[job_id]
        if current_index + 1 >= len(self._jobs):
            return None
        return self._jobs[current_index + 1]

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
        return f"Pipeline(pipeline_id={self.pipeline_id}, jobs={self._jobs})"
