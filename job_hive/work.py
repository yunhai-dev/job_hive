import time
import traceback
import pickle
from concurrent.futures import ProcessPoolExecutor
from functools import wraps
from typing import TYPE_CHECKING, Optional

from job_hive.core import Status
from job_hive.job import Job
from job_hive.logger import LiveLogger
from job_hive.utils import get_now, import_attribute

if TYPE_CHECKING:
    from job_hive.queue import RedisQueue
    from job_hive import Group, Pipeline


def execute_pipeline(jobs_serialized, *args, **kwargs):
    """
    Execute a pipeline of jobs sequentially.

    Args:
        jobs_serialized: List of serialized job data
        *args: Initial arguments for the first job
        **kwargs: Initial keyword arguments for the first job

    Returns:
        The result of the last job in the pipeline
    """
    logger = LiveLogger()
    current_result = None
    total_steps = len(jobs_serialized)

    logger.info(f"Starting pipeline execution with {total_steps} steps")

    for i, job_data in enumerate(jobs_serialized):
        step_num = i + 1
        transformed_data = {}
        for key, value in job_data.items():
            if key in {'args', 'kwargs', 'result', 'error'}:
                transformed_data[key] = pickle.loads(value) if value else (() if key in {'args', 'kwargs'} else None)
            else:
                transformed_data[key] = value

        job = Job._loads(transformed_data)
        func = import_attribute(job.func)
        if hasattr(func, '__wrapped__'):
            func = func.__wrapped__

        func_name = job.func.split('.')[-1]
        logger.info(f"Pipeline step {step_num}/{total_steps}: Executing {func_name}")

        if i == 0:
            job_args = args if args else job._args
            job_kwargs = kwargs if kwargs else job._kwargs
        else:
            job_args = (current_result,) if current_result is not None else ()
            job_kwargs = {}

        try:
            current_result = func(*job_args, **job_kwargs)
            logger.info(f"Pipeline step {step_num}/{total_steps}: {func_name} completed successfully")
        except Exception as e:
            error_msg = f"Pipeline failed at step {step_num}/{total_steps} ({func_name}): {str(e)}"
            logger.error(error_msg)
            logger.error(f"Stack trace:\n{traceback.format_exc()}")
            raise

    logger.info(f"Pipeline completed successfully with {total_steps} steps")
    return current_result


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
                for job_id, (future, job) in run_jobs.items():
                    if not future.done():
                        flush_jobs[job_id] = (future, job)
                        continue
                    job.query["ended_at"] = get_now()
                    try:
                        job.query["result"] = str(future.result())
                        job.query["status"] = Status.SUCCESS.value
                        self.logger.info(f"Successes job: {job.job_id}")
                        self._queue.ttl(job.job_id, result_ttl)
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
                future = self._process_pool.submit(job)
                run_jobs[job.job_id] = (future, job)
                self._queue.update_status(job)

    def get_job(self, job_id: str) -> Optional['Job']:
        return self._queue.get_job(job_id)

    def wait(self, job_id: str, timeout: Optional[int] = None) -> Optional['Job']:
        """
        Wait for a job to complete.

        Args:
            job_id: The ID of the job to wait for
            timeout: Maximum time to wait in seconds (None for no timeout)

        Returns:
            The completed Job object, or None if job not found or timed out
        """
        start_time = time.time()
        while True:
            job: Job = self.get_job(job_id)
            if job is None:
                return None
            if job.status in (Status.SUCCESS, Status.FAILURE):
                return job
            if timeout is not None and (time.time() - start_time) > timeout:
                return None
            time.sleep(1)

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

    def pipeline_commit(self, pipeline: 'Pipeline', *args, **kwargs) -> str:
        """
        Commit a pipeline of jobs to the queue. The jobs will be executed
        sequentially, with the output of each job becoming the input to the next.

        Args:
            pipeline: The Pipeline object containing the jobs to execute
            *args: Initial arguments for the first job
            **kwargs: Initial keyword arguments for the first job

        Returns:
            The job ID of the pipeline job
        """
        with pipeline:
            jobs_serialized = [job.dumps() for job in pipeline.jobs]
            job = Job(execute_pipeline, jobs_serialized, *args, **kwargs)
            self._queue.enqueue(job)
        return job.job_id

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
