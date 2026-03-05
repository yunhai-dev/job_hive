from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    def __init__(self, *args: 'Job') -> None:
        self._tasks = list(args)
        self._locked = False

    def add_task(self, job: 'Job'):
        self._tasks.append(job)

    @property
    def tasks(self):
        return self._tasks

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
        return len(self._tasks)

    def __repr__(self):
        return f"Pipeline(tasks={self._tasks})"

    def execute(self, *args, **kwargs) -> Any:
        if not self._tasks:
            return None
        
        result = None
        for i, task in enumerate(self._tasks):
            if i == 0:
                result = task.func(*args, **kwargs)
            else:
                result = task.func(result)
        
        return result
