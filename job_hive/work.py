import time
import traceback
from concurrent.futures import ProcessPoolExecutor
from functools import wraps
from typing import TYPE_CHECKING, Optional

from job_hive.core import Status
from job_hive.job import Job
from job_hive.logger import LiveLogger
from job_hive.utils import get_now

if TYPE_CHECKING:
    from job_hive.queue import RedisQueue
    from job_hive import Group, Pipeline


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
                        job_result = future.result()
                        job.query["result"] = str(job_result)
                        job.query["status"] = Status.SUCCESS.value
                        self.logger.info(f"Successes job: {job.job_id}")
                        self._queue.ttl(job.job_id, result_ttl)
                        
                        self._handle_pipeline_next_job(job, job_result, result_ttl)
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

    def _handle_pipeline_next_job(self, job: 'Job', job_result, result_ttl: int):
        """
        Handles the next job in the pipeline if the current job is part of a pipeline.
        """
        pipeline_id = job.query.get("pipeline_id")
        if not pipeline_id:
            return
        
        pipeline_data = self._queue.get_pipeline(pipeline_id)
        if not pipeline_data:
            return
        
        job_ids = pipeline_data["job_ids"]
        current_index = pipeline_data["current_index"]
        pipeline_ttl = pipeline_data["result_ttl"]
        
        next_index = current_index + 1
        if next_index >= len(job_ids):
            self.logger.info(f"Pipeline {pipeline_id} completed successfully")
            return
        
        next_job_id = job_ids[next_index]
        next_job = self._queue.get_job(next_job_id)
        
        if next_job:
            if job_result is not None:
                if isinstance(job_result, tuple):
                    next_job._args = job_result
                    next_job._kwargs = {}
                elif isinstance(job_result, dict):
                    next_job._args = tuple()
                    next_job._kwargs = job_result
                else:
                    next_job._args = (job_result,)
                    next_job._kwargs = {}
            
            self._queue.enqueue(next_job)
            self._queue.link_job_to_pipeline(next_job.job_id, pipeline_id)
            self._queue.update_pipeline_index(pipeline_id, next_index)
            self.logger.info(f"Enqueued next job {next_job.job_id} in pipeline {pipeline_id}")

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

    def pipeline_commit(self, pipeline: 'Pipeline', result_ttl: int = 24 * 60 * 60):
        """
        Commit a pipeline of jobs to the queue.
        The first job will be enqueued immediately, and subsequent jobs
        will be executed sequentially with each job receiving the result
        of the previous job as input.
        """
        with pipeline:
            if not pipeline.jobs:
                return pipeline

            job_ids = [job.job_id for job in pipeline.jobs]
            self._queue.save_pipeline(pipeline.pipeline_id, job_ids, result_ttl)

            pipeline.prepare_first_job()

            for job in pipeline.jobs:
                self._queue.conn.hset(
                    name=f"hive:job:{job.job_id}",
                    mapping=job.dumps()
                )
                self._queue.ttl(job.job_id, result_ttl * 2)

            first_job = pipeline.first_job
            self._queue.conn.rpush(
                self._queue._queue_name,
                first_job.job_id
            )
            self._queue.link_job_to_pipeline(first_job.job_id, pipeline.pipeline_id)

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
