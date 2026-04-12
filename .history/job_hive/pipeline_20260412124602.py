
import pickle
import uuid
from typing import TYPE_CHECKING, Any

from job_hive.core import Status
from job_hive.utils import import_attribute, get_now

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
        self.pipeline_id = str(uuid.uuid4())
        self._initial_args = ()
        self._initial_kwargs = {}
        self.query = {
            "status": Status.PENDING.value,
            "created_at": get_now(),
        }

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
        self._initial_args = args
        self._initial_kwargs = kwargs

    @staticmethod
    def _get_func_path(func):
        return '{0}.{1}'.format(func.__module__, func.__qualname__)

    @staticmethod
    def _serialize_jobs(jobs):
        return pickle.dumps([job.dumps() for job in jobs])

    @staticmethod
    def _deserialize_jobs(serialized):
        from job_hive.job import Job
        job_dicts = pickle.loads(serialized)
        return [Job._loads(job_dict) for job_dict in job_dicts]

    def dumps(self) -&gt; dict:
        return {
            "pipeline_id": self.pipeline_id,
            "jobs": self._serialize_jobs(self._jobs),
            "initial_args": pickle.dumps(self._initial_args),
            "initial_kwargs": pickle.dumps(self._initial_kwargs),
            "created_at": self.query.get("created_at", ''),
            "started_at": self.query.get("started_at", ''),
            "ended_at": self.query.get("ended_at", ''),
            "status": self.query.get("status", Status.PENDING.value),
            "result": pickle.dumps(self.query.get("result", None)),
            "error": pickle.dumps(self.query.get("error", None)),
        }

    @staticmethod
    def _loads(obj: dict) -&gt; 'Pipeline':
        from job_hive.job import Job
        jobs = Pipeline._deserialize_jobs(obj["jobs"])
        pipeline = Pipeline(*jobs)
        pipeline.pipeline_id = obj["pipeline_id"]
        pipeline._initial_args = pickle.loads(obj["initial_args"])
        pipeline._initial_kwargs = pickle.loads(obj["initial_kwargs"])
        
        for key in ["created_at", "ended_at", "started_at", "status", "result", "error"]:
            if key in obj:
                if key in ["result", "error"]:
                    pipeline.query[key] = pickle.loads(obj[key])
                else:
                    pipeline.query[key] = obj.get(key, '')
        return pipeline

    def __call__(self, *args, **kwargs):
        current_args = self._initial_args if not args else args
        current_kwargs = self._initial_kwargs if not kwargs else kwargs
        last_result = None
        
        for job in self._jobs:
            func = import_attribute(job.func)
            if hasattr(func, '__wrapped__'):
                func = func.__wrapped__
            last_result = func(*current_args, **current_kwargs)
            current_args = (last_result,)
            current_kwargs = {}
        
        return last_result

