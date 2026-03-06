import pickle
import uuid
from typing import TYPE_CHECKING, Any, Optional, List

from job_hive.core import Status
from job_hive.utils import get_now

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    Each job's output becomes the next job's input.
    """

    def __init__(self, *args: 'Job') -> None:
        self._pipeline_id = str(uuid.uuid4())
        self._jobs = list(args)
        self._locked = False
        self._initial_input: Any = None
        self._current_index = 0
        self._status = Status.PENDING.value
        self._result: Any = None

    @property
    def pipeline_id(self) -> str:
        return self._pipeline_id

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        self._jobs.append(delay_job)

    @property
    def jobs(self) -> List['Job']:
        return self._jobs

    @property
    def lock(self) -> bool:
        return self._locked

    @property
    def initial_input(self) -> Any:
        return self._initial_input

    def set_initial_input(self, value: Any):
        """
        Sets the initial input for the first job in the pipeline.
        """
        self._initial_input = value

    @property
    def current_index(self) -> int:
        return self._current_index

    def increment_index(self):
        """
        Move to the next job in the pipeline.
        """
        self._current_index += 1

    @property
    def status(self) -> Status:
        return Status(self._status)

    @status.setter
    def status(self, value: Status):
        self._status = value.value

    @property
    def result(self) -> Any:
        return self._result

    def set_result(self, value: Any):
        """
        Set the final result of the pipeline.
        """
        self._result = value

    def is_completed(self) -> bool:
        """
        Check if all jobs in the pipeline have been executed.
        """
        return self._current_index >= len(self._jobs)

    def get_current_job(self) -> Optional['Job']:
        """
        Get the current job to be executed.
        """
        if self._current_index < len(self._jobs):
            return self._jobs[self._current_index]
        return None

    def dumps(self) -> dict:
        """
        Serialize the pipeline to a dictionary for storage.
        """
        return {
            "pipeline_id": self._pipeline_id,
            "jobs": [job.job_id for job in self._jobs],
            "locked": self._locked,
            "initial_input": pickle.dumps(self._initial_input),
            "current_index": self._current_index,
            "status": self._status,
            "result": pickle.dumps(self._result) if self._result is not None else b'',
        }

    @staticmethod
    def _loads(obj: dict, jobs: List['Job']) -> 'Pipeline':
        """
        Deserialize a pipeline from a dictionary.
        """
        pipeline = Pipeline.__new__(Pipeline)
        pipeline._pipeline_id = obj["pipeline_id"]
        pipeline._jobs = jobs
        pipeline._locked = obj["locked"]
        pipeline._initial_input = pickle.loads(obj["initial_input"]) if obj["initial_input"] else None
        pipeline._current_index = obj["current_index"]
        pipeline._status = obj["status"]
        pipeline._result = pickle.loads(obj["result"]) if obj["result"] else None
        return pipeline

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
        return f"Pipeline(pipeline_id={self._pipeline_id}, jobs={self._jobs}, current_index={self._current_index})"
