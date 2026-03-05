import pickle
from typing import TYPE_CHECKING, List, Any, Optional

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

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        self._jobs.append(delay_job)

    @property
    def jobs(self):
        return self._jobs

    @property
    def first_job(self) -> Optional['Job']:
        """
        Returns the first job in the pipeline.
        """
        if not self._jobs:
            return None
        return self._jobs[0]

    @property
    def last_job(self) -> Optional['Job']:
        """
        Returns the last job in the pipeline.
        """
        if not self._jobs:
            return None
        return self._jobs[-1]

    @property
    def lock(self):
        return self._locked

    def execute(self, initial_input: Any = None) -> Any:
        """
        Execute all jobs in the pipeline sequentially.
        The output of each job becomes the input of the next job.

        :param initial_input: The initial input for the first job
        :return: The result of the last job
        """
        if not self._jobs:
            raise ValueError("Pipeline is empty")

        result = initial_input
        for i, job in enumerate(self._jobs):
            if i == 0 and initial_input is not None:
                # 第一个任务，使用初始输入作为第一个参数
                job._args = (initial_input,) + job._args[1:]
            elif i > 0 and result is not None:
                # 后续任务，使用上一个任务的结果作为第一个参数
                job._args = (result,) + job._args[1:]

            result = job()

        return result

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
