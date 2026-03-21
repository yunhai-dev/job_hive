from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    Tasks will be executed in the order they are passed, with the result of each task
    being passed as the input to the next task.
    """

    def __init__(self, *args: 'Job') -> None:
        self._tasks = list(args)
        self._locked = False
        self._result = None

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

    @property
    def result(self):
        return self._result

    def __enter__(self):
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self):
        return len(self._tasks)

    def __repr__(self):
        return f"Pipeline(tasks={self._tasks})"
