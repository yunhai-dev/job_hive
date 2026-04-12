
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    Jobs are executed in order, and the result of each job
    is passed as the input to the next job.
    """

    def __init__(self, *args: 'Job') -&gt; None:
        self._jobs = list(args)
        self._locked = False
        self._job_inputs: list[Any] = []
        self._job_outputs: list[Any] = []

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
        self._job_inputs.append((args, kwargs))

    def update_job_inputs(self, prev_result: Any, job_index: int):
        """
        Updates the input for the next job based on the previous result.
        """
        if job_index &lt; len(self._jobs):
            self._job_inputs.append(((prev_result,), {}))

    def prepare_jobs(self):
        """
        Prepares all jobs with their respective inputs.
        """
        for i, job in enumerate(self._jobs):
            if i &lt; len(self._job_inputs):
                args, kwargs = self._job_inputs[i]
                job._args = args
                job._kwargs = kwargs

