import time
import traceback
from concurrent.futures import ProcessPoolExecutor
from functools import wraps
from typing import TYPE_CHECKING, Optional, Any

from job_hive.core import Status
from job_hive.job import Job
from job_hive.logger import LiveLogger
from job_hive.utils import get_now, import_attribute

if TYPE_CHECKING:
    from job_hive.queue import RedisQueue
    from job_hive import Group
    from job_hive.pipeline import Pipeline


class HiveWork:
    def __init__(self, queue: 'RedisQueue'):
        self.logger: Optional[LiveLogger] = None
        self._queue = queue
        self._process_pool: Optional[ProcessPoolExecutor] = None

    def push(self, func, *args, **kwargs) -> str:
        job = Job(func, *args, **kwargs)
        self._queue.enqueue(job)
        return job.job_id

    def pop(self) -> Optional['Job']:
        return self._queue.dequeue()

    def work(self, prefetching: int = 1, waiting: int = 3, concurrent: int = 1, result_ttl: int = 24 * 60 * 60):
        self.logger = LiveLogger()
        self.logger.info(r"""
   $$$$$\  $$$$$$\  $$$$$$$\          $$\   $$\ $$$$$$\ $$\    $$\ $$$$$$$$\ 
   \__$$ |$$  __$$\ $$  __$$\         $$ |  $$ |\_$$  _|$$ |   $$ |$$  _____|
      $$ |$$ /  $$ |$$ |  $$ |        $$ |  $$ |  $$ |  $$ |   $$ |$$ |      
      $$ |$$ |  $$ |$$$$$$$\ |$$$$$$\ $$$$$$$$ |  $$ |  \$$\  $$  |$$$$$\    
$$\   $$ |$$ |  $$ |$$  __$$\ \______|$$  __$$ |  $$ |   \$$\$$  / $$  __|   
$$ |  $$ |$$ |  $$ |$$ |  $$ |        $$ |  $$ |  $$ |    \$$$  /  $$ |      
\$$$$$$  | $$$$$$  |$$$$$$$  |        $$ |  $$ |$$$$$$\    \$  /   $$$$$$$$\ 
 \______/  \______/ \_______/         \__|  \__|\______|    \_/    \________|

prefetching: {}
waiting: {}
concurrent: {}
result ttl: {}
Started work...
""".format(prefetching, waiting, concurrent, result_ttl))
        self._process_pool = ProcessPoolExecutor(max_workers=concurrent)
        run_jobs = {}
        while True:
            if len(run_jobs) >= prefetching:
                flush_jobs = {}
                for job_id, (future, job, pipeline_id) in run_jobs.items():
                    if not future.done():
                        flush_jobs[job_id] = (future, job, pipeline_id)
                        continue
                    job.query["ended_at"] = get_now()
                    try:
                        result = future.result()
                        job.query["result"] = str(result)
                        job.query["status"] = Status.SUCCESS.value
                        self.logger.info(f"Successes job: {job.job_id}")
                        self._queue.ttl(job.job_id, result_ttl)
                        
                        # Handle pipeline continuation
                        if pipeline_id:
                            self._handle_pipeline_next(pipeline_id, result, result_ttl)
                    except Exception as e:
                        job.query["error"] = "{}\n{}".format(e, traceback.format_exc())
                        job.query["status"] = Status.FAILURE.value
                        self.logger.error(f"Failures job: {job.job_id}")
                        # Mark pipeline as failed if this job was part of one
                        if pipeline_id:
                            self._mark_pipeline_failed(pipeline_id, str(e))
                    finally:
                        self._queue.update_status(job)
                run_jobs = flush_jobs
            else:
                job = self.pop()
                if job is None:
                    time.sleep(waiting)
                    continue
                
                # Check if this job is part of a pipeline
                pipeline_id = self._get_pipeline_id_for_job(job.job_id)
                
                # If it's a pipeline job, prepare its arguments
                if pipeline_id:
                    job = self._prepare_pipeline_job(job, pipeline_id)
                    # Update the job in Redis with the new args
                    self._queue.update_status(job)
                
                self.logger.info(f"Started job: {job.job_id}")
                future = self._process_pool.submit(job)
                run_jobs[job.job_id] = (future, job, pipeline_id)
                self._queue.update_status(job)

    def _get_pipeline_id_for_job(self, job_id: str) -> Optional[str]:
        """
        Check if a job belongs to a pipeline and return the pipeline_id.
        """
        return self._queue.get_pipeline_id_for_job(job_id)

    def _prepare_pipeline_job(self, job: 'Job', pipeline_id: str) -> 'Job':
        """
        Prepare a job that is part of a pipeline by setting its input arguments.
        The input is either the initial_input (for the first job) or the previous job's result.
        """
        pipeline_data = self._queue.get_pipeline(pipeline_id)
        if pipeline_data:
            import pickle
            import ast
            current_index = pipeline_data.get("current_index", 0)
            job_ids = pipeline_data.get("jobs", [])
            
            # Find the index of current job
            try:
                job_index = job_ids.index(job.job_id)
            except ValueError:
                return job
            
            # Get the input for this job
            if job_index == 0:
                # First job uses initial_input
                input_value = pickle.loads(pipeline_data.get("initial_input", b'')) if pipeline_data.get("initial_input") else None
            else:
                # Subsequent jobs use previous job's result
                prev_job_id = job_ids[job_index - 1]
                prev_job = self._queue.get_job(prev_job_id)
                if prev_job:
                    result = prev_job.result
                    # Try to convert result back to its original type
                    if isinstance(result, str):
                        try:
                            # Try to evaluate as a literal (int, float, list, dict, etc.)
                            input_value = ast.literal_eval(result)
                        except (ValueError, SyntaxError):
                            # If that fails, keep it as a string
                            input_value = result
                    else:
                        input_value = result
                else:
                    input_value = None
            
            # Update job's args with the input value
            # The first arg is replaced with the pipeline input
            if job._args:
                new_args = (input_value,) + job._args[1:]
                job._args = new_args
            else:
                job._args = (input_value,)
        
        return job

    def _handle_pipeline_next(self, pipeline_id: str, result: Any, result_ttl: int):
        """
        Handle the next step in a pipeline after a job completes.
        If there are more jobs, update the pipeline state.
        If this was the last job, set the pipeline result.
        """
        pipeline_data = self._queue.get_pipeline(pipeline_id)
        if not pipeline_data:
            return
        
        import pickle
        current_index = pipeline_data.get("current_index", 0)
        job_ids = pipeline_data.get("jobs", [])
        
        # Move to next index
        current_index += 1
        pipeline_data["current_index"] = current_index
        
        if current_index >= len(job_ids):
            # Pipeline completed
            pipeline_data["status"] = Status.SUCCESS.value
            pipeline_data["result"] = pickle.dumps(result)
            if self.logger:
                self.logger.info(f"Pipeline {pipeline_id} completed with result: {result}")
        
        self._queue.update_pipeline(pipeline_id, pipeline_data)

    def _mark_pipeline_failed(self, pipeline_id: str, error: str):
        """
        Mark a pipeline as failed.
        """
        pipeline_data = self._queue.get_pipeline(pipeline_id)
        if pipeline_data:
            pipeline_data["status"] = Status.FAILURE.value
            pipeline_data["error"] = error
            self._queue.update_pipeline(pipeline_id, pipeline_data)
            if self.logger:
                self.logger.error(f"Pipeline {pipeline_id} failed: {error}")

    def get_job(self, job_id: str) -> Optional['Job']:
        return self._queue.get_job(job_id)

    def wait(self, job_id: str) -> Optional['Job']:
        while True:
            job: Job = self.get_job(job_id)
            if job is None: return None
            if job.status in (Status.SUCCESS, Status.FAILURE):
                return job
            time.sleep(5)

    def task(self):
        def decorator(func):
            @wraps(func)
            def wrapper(*args, **kwargs) -> str:
                return self.push(func, *args, **kwargs)

            return wrapper

        return decorator

    def delay_task(self):
        def decorator(func):
            @wraps(func)
            def wrapper(*args, **kwargs) -> 'Job':
                job = Job(func, *args, **kwargs)
                return job

            return wrapper

        return decorator

    def group_commit(self, group: 'Group'):
        """
        Commit a group of jobs to the queue.
        """
        with group:
            self._queue.enqueue(*group.jobs)
        return group

    def pipeline_commit(self, pipeline: 'Pipeline', initial_input: Any = None):
        """
        Commit a pipeline of jobs to the queue.
        Jobs will be executed sequentially, with each job's output becoming the next job's input.
        
        :param pipeline: The Pipeline object containing the jobs
        :param initial_input: The initial input for the first job in the pipeline
        :return: The pipeline object
        """
        with pipeline:
            # Set initial input
            pipeline.set_initial_input(initial_input)
            
            # Store pipeline metadata
            self._queue.save_pipeline(pipeline)
            
            # Enqueue all jobs in the pipeline
            self._queue.enqueue(*pipeline.jobs)
            
            # Store job-to-pipeline mapping
            for job in pipeline.jobs:
                self._queue.set_job_pipeline_mapping(job.job_id, pipeline.pipeline_id)
        
        return pipeline

    def get_pipeline(self, pipeline_id: str) -> Optional[dict]:
        """
        Get pipeline information by pipeline_id.
        """
        return self._queue.get_pipeline(pipeline_id)

    def wait_pipeline(self, pipeline_id: str) -> Optional[dict]:
        """
        Wait for a pipeline to complete.
        """
        while True:
            pipeline_data = self._queue.get_pipeline(pipeline_id)
            if pipeline_data is None:
                return None
            status = pipeline_data.get("status", Status.PENDING.value)
            if status in (Status.SUCCESS.value, Status.FAILURE.value):
                return pipeline_data
            time.sleep(5)

    def __len__(self) -> int:
        return self._queue.size

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._process_pool is None:
            return
        self._process_pool.shutdown()

    def __enter__(self):
        return self

    def __del__(self):
        if self._process_pool is None:
            return
        self._process_pool.shutdown()

    def __repr__(self):
        return f"<HiveWork queue={self._queue}>"
