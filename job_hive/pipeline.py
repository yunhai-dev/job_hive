from typing import TYPE_CHECKING, Optional, Any
import uuid

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    Jobs are executed sequentially, with the result of one job passing to the next.
    """

    def __init__(self, *args: 'Job') -> None:
        self.pipeline_id = str(uuid.uuid4())
        self._jobs = list(args)
        self._locked = False
        self._current_task_index = 0
        self._initial_input: Any = None
        self._final_result: Any = None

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
    def current_task_index(self):
        return self._current_task_index

    @current_task_index.setter
    def current_task_index(self, value: int):
        self._current_task_index = value

    @property
    def initial_input(self):
        return self._initial_input

    @initial_input.setter
    def initial_input(self, value: Any):
        self._initial_input = value

    @property
    def final_result(self):
        return self._final_result

    @final_result.setter
    def final_result(self, value: Any):
        self._final_result = value

    @property
    def is_complete(self) -> bool:
        return self._current_task_index >= len(self._jobs)

    @property
    def current_job(self) -> Optional['Job']:
        if self.is_complete:
            return None
        return self._jobs[self._current_task_index]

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
        return f"Pipeline(jobs={self._jobs}, current_index={self._current_task_index})"
