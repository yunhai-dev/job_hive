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
        # Track active pipelines: pipeline_id -> Pipeline instance
        self._active_pipelines: dict[str, 'Pipeline'] = {}
        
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
                        
                        # Handle pipeline job completion
                        pipeline_id = job.query.get("pipeline_id")
                        if pipeline_id:
                            self._handle_pipeline_job_completion(pipeline_id, job, result)
                            
                    except Exception as e:
                        job.query["error"] = "{}\n{}".format(e, traceback.format_exc())
                        job.query["status"] = Status.FAILURE.value
                        self.logger.error(f"Failures job: {job.job_id}")
                        
                        # Handle pipeline job failure
                        pipeline_id = job.query.get("pipeline_id")
                        if pipeline_id:
                            self._handle_pipeline_job_failure(pipeline_id, job, str(e))
                            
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

    def _handle_pipeline_job_completion(self, pipeline_id: str, completed_job: 'Job', result: any):
        """
        Handle completion of a job that is part of a pipeline.
        If there are more jobs in the pipeline, enqueue the next one with the result as input.
        """
        from job_hive.pipeline import Pipeline
        # Get or create pipeline tracking info
        if pipeline_id not in self._active_pipelines:
            # Reconstruct pipeline from job info if needed
            # For now, we track pipeline jobs by their pipeline_id
            pass
        # Check if this job has a next_job_id (set during pipeline_commit)
        next_job_id = completed_job.query.get("next_pipeline_job_id")
        if next_job_id:
            next_job = self._queue.get_job(next_job_id)
            if next_job:
                # Set the result as the next job's input
                if isinstance(result, (list, tuple)):
                    next_job._args = result
                else:
                    next_job._args = (result,)
                # Enqueue the next job
                self._queue.enqueue(next_job)
                self.logger.info(f"Enqueued next pipeline job: {next_job.job_id}")

    def _handle_pipeline_job_failure(self, pipeline_id: str, failed_job: 'Job', error: str):
        """
        Handle failure of a job that is part of a pipeline.
        Mark the entire pipeline as failed.
        """
        self.logger.error(f"Pipeline {pipeline_id} failed at job {failed_job.job_id}: {error}")
        # Mark all remaining jobs in pipeline as skipped/failed
        # This is handled by not enqueuing subsequent jobs

    def pipeline_commit(self, pipeline: 'Pipeline', *args, **kwargs):
        """
        Commit a pipeline of jobs to the queue.
        The jobs will be executed sequentially, with each job's output
        passed as input to the next job.
        
        :param pipeline: Pipeline instance containing ordered jobs
        :param args: Initial arguments for the first job
        :param kwargs: Initial keyword arguments for the first job
        :return: The pipeline instance
        """
        with pipeline:
            jobs = pipeline.jobs
            if not jobs:
                raise ValueError("Pipeline must contain at least one job")
            
            # Set initial input for the first job
            first_job = jobs[0]
            if args:
                first_job._args = args
            if kwargs:
                first_job._kwargs = {**first_job._kwargs, **kwargs}
            
            # Link jobs together and mark with pipeline info
            for i, job in enumerate(jobs):
                job.query["pipeline_id"] = pipeline.pipeline_id
                job.query["is_pipeline_job"] = True
                job.query["pipeline_index"] = i
                job.query["pipeline_total"] = len(jobs)
                
                # Link to next job if not the last one
                if i < len(jobs) - 1:
                    next_job = jobs[i + 1]
                    job.query["next_pipeline_job_id"] = next_job.job_id
                else:
                    job.query["is_last_pipeline_job"] = True
            
            # Store all jobs in Redis and enqueue only the first one
            for i, job in enumerate(jobs):
                # Store job data in Redis hash
                job_data = job.dumps()
                # Convert all values to bytes for Redis storage
                redis_data = {}
                for key, value in job_data.items():
                    if isinstance(value, bytes):
                        redis_data[key] = value
                    else:
                        redis_data[key] = str(value).encode('utf-8')
                
                self._queue.conn.hset(
                    name=f"hive:job:{job.job_id}",
                    mapping=redis_data
                )
                if i == 0:
                    # Only enqueue the first job to the queue list
                    self._queue.conn.rpush(self._queue._queue_name, job.job_id)
            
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