import pickle
from typing import TYPE_CHECKING, Any, Optional, List, Tuple

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    Each job's output becomes the next job's input.
    """

    def __init__(self, *tasks: 'Job') -> None:
        self._tasks = list(tasks)
        self._locked = False
        self._initial_args: Optional[Tuple] = None
        self._initial_kwargs: Optional[dict] = None

    def add_task(self, task: 'Job'):
        """
        Adds a task to the pipeline.
        """
        self._tasks.append(task)

    @property
    def tasks(self):
        return self._tasks

    @property
    def lock(self):
        return self._locked

    def set_initial_params(self, *args, **kwargs):
        """
        Set the initial parameters for the first task in the pipeline.
        """
        self._initial_args = args
        self._initial_kwargs = kwargs

    def serialize(self) -> bytes:
        """
        Serialize the pipeline to bytes for storage.
        """
        return pickle.dumps({
            'tasks': self._tasks,
            'initial_args': self._initial_args,
            'initial_kwargs': self._initial_kwargs,
        })

    @staticmethod
    def deserialize(data: bytes) -> 'Pipeline':
        """
        Deserialize a pipeline from bytes.
        """
        obj = pickle.loads(data)
        pipeline = Pipeline.__new__(Pipeline)
        pipeline._tasks = obj['tasks']
        pipeline._locked = True  # 反序列化的 pipeline 已提交
        pipeline._initial_args = obj['initial_args']
        pipeline._initial_kwargs = obj['initial_kwargs']
        return pipeline

    def __enter__(self):
        if self._locked:
            raise RuntimeError("Pipeline cannot be reused after commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self):
        return len(self._tasks)

    def __repr__(self):
        return f"Pipeline(tasks={self._tasks})"
