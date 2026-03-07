from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    Represents a pipeline of jobs in the job hive.
    Jobs in the pipeline are executed in sequence, with the output of 
    each job serving as the input to the next one.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs = list(args)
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

    def get_jobs_data(self) -> list:
        """
        Returns the serialized jobs data needed for pipeline execution.
        """
        jobs_data = []
        for job in self._jobs:
            jobs_data.append({
                'func': job.func,
                'args': job._args,
                'kwargs': job._kwargs,
            })
        return jobs_data

    @staticmethod
    def execute_pipeline(jobs_data: list, *args, **kwargs) -> Any:
        """
        Executes a pipeline of jobs in sequence, passing the result of 
        each job as the input to the next one.
        """
        from job_hive.utils import import_attribute

        current_result = None
        for i, job_data in enumerate(jobs_data):
            func = import_attribute(job_data['func'])
            if hasattr(func, '__wrapped__'):
                func = func.__wrapped__
            
            if i == 0:
                current_result = func(*args, **kwargs)
            else:
                if isinstance(current_result, tuple):
                    current_result = func(*current_result)
                else:
                    current_result = func(current_result)
        return current_result

    def execute(self, *args, **kwargs) -> Any:
        """
        Directly executes the pipeline with the given initial arguments.
        """
        if not self._jobs:
            return None
        jobs_data = self.get_jobs_data()
        return self.execute_pipeline(jobs_data, *args, **kwargs)
