from typing import TYPE_CHECKING, Any, List, Optional

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    Jobs in the pipeline will be executed sequentially, with the result of
    each job passed as the argument to the next job.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs: List['Job'] = list(args)
        self._locked: bool = False
        self._current_index: int = 0

    def add_task(self, job: 'Job') -> None:
        """
        Adds a job to the pipeline.
        """
        self._jobs.append(job)

    @property
    def jobs(self) -> List['Job']:
        return self._jobs

    @property
    def lock(self) -> bool:
        return self._locked

    @property
    def current_job(self) -> Optional['Job']:
        """
        Returns the current job being executed.
        """
        if 0 <= self._current_index < len(self._jobs):
            return self._jobs[self._current_index]
        return None

    @property
    def current_index(self) -> int:
        return self._current_index

    @current_index.setter
    def current_index(self, value: int) -> None:
        self._current_index = value

    def has_next(self) -> bool:
        """
        Returns True if there are more jobs to execute.
        """
        return self._current_index < len(self._jobs) - 1

    def get_next_job(self, result: Any) -> Optional['Job']:
        """
        Returns the next job with the result of the previous job as its argument.
        """
        if not self.has_next():
            return None

        self._current_index += 1
        next_job = self._jobs[self._current_index]
        next_job._args = (result,)
        next_job._kwargs = {}
        return next_job

    def reset(self) -> None:
        """
        Resets the pipeline to its initial state.
        """
        self._current_index = 0

    def __enter__(self) -> 'Pipeline':
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self) -> int:
        return len(self._jobs)

    def __repr__(self) -> str:
        return f"Pipeline(jobs={self._jobs}, current_index={self._current_index})"
