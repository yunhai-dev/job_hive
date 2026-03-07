from typing import TYPE_CHECKING, Callable, List, Any

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of tasks in the job hive.
    Tasks will be executed in the order they are passed, and the result of each task
    will be passed as the input parameter to the next task.
    """

    def __init__(self, *tasks: Callable) -> None:
        """
        Initialize a pipeline with a sequence of tasks.
        
        Args:
            *tasks: Callable objects representing the tasks in the pipeline.
        """
        self._tasks = list(tasks)
        self._locked = False

    def add_task(self, task: Callable) -> None:
        """
        Adds a task to the pipeline.
        
        Args:
            task: Callable object representing the task to add.
        """
        if self._locked:
            raise RuntimeError("Pipeline cannot be modified after being locked")
        self._tasks.append(task)

    @property
    def tasks(self) -> List[Callable]:
        """
        Get the list of tasks in the pipeline.
        """
        return self._tasks

    @property
    def lock(self) -> bool:
        """
        Check if the pipeline is locked.
        """
        return self._locked

    @staticmethod
    def execute(tasks, *args, **kwargs) -> Any:
        """
        Execute the pipeline of tasks.
        
        Args:
            tasks: List of callable objects representing the tasks in the pipeline.
            *args: Positional arguments for the first task in the pipeline.
            **kwargs: Keyword arguments for the first task in the pipeline.
            
        Returns:
            The result of the last task in the pipeline.
        """
        if not tasks:
            raise RuntimeError("Pipeline has no tasks to execute")
        
        # Get the initial input for the pipeline
        result = None
        
        # Execute each task in the pipeline
        for i, task in enumerate(tasks):
            if i == 0:
                # First task uses the original arguments
                result = task(*args, **kwargs)
            else:
                # Subsequent tasks use the previous result as input
                result = task(result)
        
        return result

    def __enter__(self):
        """
        Enter the context manager.
        """
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """
        Exit the context manager.
        """
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self) -> int:
        """
        Get the number of tasks in the pipeline.
        """
        return len(self._tasks)

    def __repr__(self) -> str:
        """
        Get the string representation of the pipeline.
        """
        return f"Pipeline(tasks={[task.__name__ for task in self._tasks]})"
