import time
import traceback
from concurrent.futures import ProcessPoolExecutor
from functools import wraps
from typing import TYPE_CHECKING, Optional

from job_hive.core import Status
from job_hive.job import Job
from job_hive.logger import LiveLogger
from job_hive.utils import get_now, import_attribute

if TYPE_CHECKING:
    from job_hive.queue import RedisQueue
    from job_hive import Group
    from job_hive import Pipeline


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

    def _execute_job_with_pipeline(self, job: 'Job') -> any:
        """
        Execute a job with pipeline support.
        If the job is part of a pipeline and not the first job,
        wait for the previous job to complete and use its result as input.
        """
        # Check if job is part of a pipeline
        pipeline_id = self._queue.get_job_pipeline_id(job.job_id)
        
        if pipeline_id:
            # Get pipeline info
            pipeline_data = self._queue.get_pipeline(pipeline_id)
            if pipeline_data:
                job_ids = pipeline_data.get('job_ids', [])
                
                if job_ids and job.job_id in job_ids:
                    job_index = job_ids.index(job.job_id)
                    
                    if job_index == 0:
                        # First job in pipeline, use initial args
                        initial_args = pipeline_data.get('initial_args')
                        initial_kwargs = pipeline_data.get('initial_kwargs')
                        if initial_args is not None or initial_kwargs:
                            job.update_args(*initial_args, **initial_kwargs)
                    else:
                        # Not the first job, wait for previous job and get its result
                        prev_job_id = job_ids[job_index - 1]
                        prev_result = None
                        max_wait = 300  # Maximum wait time in seconds
                        wait_time = 0
                        
                        while wait_time < max_wait:
                            prev_job = self._queue.get_job(prev_job_id)
                            if prev_job and prev_job.status == Status.SUCCESS:
                                prev_result = self._queue.get_pipeline_result(pipeline_id, prev_job_id)
                                break
                            elif prev_job and prev_job.status == Status.FAILURE:
                                raise RuntimeError(f"Previous job {prev_job_id} in pipeline failed")
                            time.sleep(1)
                            wait_time += 1
                        
                        if prev_result is not None:
                            job.update_args(prev_result)
        
        # Execute the job
        func = import_attribute(job.func)
        if hasattr(func, '__wrapped__'):
            func = func.__wrapped__
        return func(*job.args, **job.kwargs)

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
                for job_id, (future, job) in run_jobs.items():
                    if not future.done():
                        flush_jobs[job_id] = (future, job)
                        continue
                    job.query["ended_at"] = get_now()
                    try:
                        result = future.result()
                        job.query["result"] = str(result)
                        job.query["status"] = Status.SUCCESS.value
                        self.logger.info(f"Successes job: {job.job_id}")
                        self._queue.ttl(job.job_id, result_ttl)
                        
                        # If job is part of a pipeline, save its result
                        pipeline_id = self._queue.get_job_pipeline_id(job.job_id)
                        if pipeline_id:
                            self._queue.update_pipeline_result(pipeline_id, job.job_id, result)
                    except Exception as e:
                        job.query["error"] = "{}\n{}".format(e, traceback.format_exc())
                        job.query["status"] = Status.FAILURE.value
                        self.logger.error(f"Failures job: {job.job_id}")
                    finally:
                        self._queue.update_status(job)
                run_jobs = flush_jobs
            else:
                job = self.pop()
                if job is None:
                    time.sleep(waiting)
                    continue
                self.logger.info(f"Started job: {job.job_id}")
                # Use the pipeline-aware execution method
                future = self._process_pool.submit(self._execute_job_with_pipeline, job)
                run_jobs[job.job_id] = (future, job)
                self._queue.update_status(job)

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

    def pipeline_commit(self, pipeline: 'Pipeline', *args, **kwargs):
        """
        Commit a pipeline of jobs to the queue.
        Jobs will be executed sequentially, with each job's output
        becoming the next job's input.
        
        Args:
            pipeline: The Pipeline instance containing the jobs
            *args: Initial arguments for the first job
            **kwargs: Initial keyword arguments for the first job
        """
        with pipeline:
            pipeline.set_initial_args(*args, **kwargs)
            # Save pipeline information to Redis
            self._queue.save_pipeline(pipeline)
            # Enqueue all jobs in the pipeline
            self._queue.enqueue(*pipeline.jobs)
        return pipeline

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
