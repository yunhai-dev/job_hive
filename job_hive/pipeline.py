from typing import TYPE_CHECKING, Optional, Any
import uuid
import pickle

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
        self._initial_input: Any = None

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
    def initial_input(self):
        return self._initial_input

    @initial_input.setter
    def initial_input(self, value: Any):
        self._initial_input = value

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

    def store_pipeline_info(self, queue):
        """
        Store pipeline information in Redis for distributed processing.
        """
        # Store all job IDs in order
        job_ids = [job.job_id for job in self._jobs]
        queue.conn.set(f"hive:pipeline:{self.pipeline_id}:jobs", pickle.dumps(job_ids))
        
        # Store initial input
        queue.conn.set(f"hive:pipeline:{self.pipeline_id}:initial_input", pickle.dumps(self._initial_input))
        
        # Store current step (starts at 0)
        queue.conn.set(f"hive:pipeline:{self.pipeline_id}:current_step", pickle.dumps(0))
        
        # Store total steps
        queue.conn.set(f"hive:pipeline:{self.pipeline_id}:total_steps", pickle.dumps(len(self._jobs)))

    @staticmethod
    def get_pipeline_jobs(queue, pipeline_id):
        """
        Get all job IDs for a pipeline from Redis.
        """
        data = queue.conn.get(f"hive:pipeline:{pipeline_id}:jobs")
        if data:
            return pickle.loads(data)
        return []

    @staticmethod
    def get_current_step(queue, pipeline_id):
        """
        Get current step of a pipeline from Redis.
        """
        data = queue.conn.get(f"hive:pipeline:{pipeline_id}:current_step")
        if data:
            return pickle.loads(data)
        return 0

    @staticmethod
    def increment_current_step(queue, pipeline_id):
        """
        Increment current step of a pipeline in Redis.
        """
        current_step = Pipeline.get_current_step(queue, pipeline_id)
        queue.conn.set(f"hive:pipeline:{pipeline_id}:current_step", pickle.dumps(current_step + 1))

    @staticmethod
    def get_total_steps(queue, pipeline_id):
        """
        Get total steps of a pipeline from Redis.
        """
        data = queue.conn.get(f"hive:pipeline:{pipeline_id}:total_steps")
        if data:
            return pickle.loads(data)
        return 0

    @staticmethod
    def get_initial_input(queue, pipeline_id):
        """
        Get initial input of a pipeline from Redis.
        """
        data = queue.conn.get(f"hive:pipeline:{pipeline_id}:initial_input")
        if data:
            return pickle.loads(data)
        return None

    @staticmethod
    def store_step_result(queue, pipeline_id, step, result):
        """
        Store the result of a specific step in Redis.
        """
        queue.conn.set(f"hive:pipeline:{pipeline_id}:step_result:{step}", pickle.dumps(result))

    @staticmethod
    def get_step_result(queue, pipeline_id, step):
        """
        Get the result of a specific step from Redis.
        """
        data = queue.conn.get(f"hive:pipeline:{pipeline_id}:step_result:{step}")
        if data:
            return pickle.loads(data)
        return None

    @staticmethod
    def get_final_result(queue, pipeline_id):
        """
        Get the final result of a pipeline (result of last step).
        """
        total_steps = Pipeline.get_total_steps(queue, pipeline_id)
        if total_steps > 0:
            return Pipeline.get_step_result(queue, pipeline_id, total_steps - 1)
        return None
