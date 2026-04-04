import time
import traceback
from concurrent.futures import ProcessPoolExecutor
from functools import wraps
from typing import TYPE_CHECKING, Optional, Any, Union

from job_hive.core import Status
from job_hive.job import Job
from job_hive.logger import LiveLogger
from job_hive.utils import get_now, import_attribute

if TYPE_CHECKING:
    from job_hive.queue import RedisQueue
    from job_hive import Group, Pipeline
    from job_hive.pipeline import PipelineJob


class HiveWork:
    def __init__(self, queue: 'RedisQueue'):
        self.logger: Optional[LiveLogger] = None
        self._queue = queue
        self._process_pool: Optional[ProcessPoolExecutor] = None

    def push(self, func, *args, **kwargs) -> str:
        job = Job(func, *args, **kwargs)
        self._queue.enqueue(job)
        return job.job_id

    def pop(self) -> Optional[Union['Job', 'PipelineJob']]:
        return self._queue.dequeue()

    @staticmethod
    def _execute_pipeline(pipeline_job: 'PipelineJob'):
        """
        Execute a pipeline job sequentially.
        The output of each job becomes the input of the next job.
        Returns the final result.
        """
        return pipeline_job.execute()

    def work(self, prefetching: int = 1, waiting: int = 3, concurrent: int = 1, result_ttl: int = 24 * 60 * 60):
        from job_hive.pipeline import PipelineJob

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
        run_pipelines = {}
        while True:
            # Handle completed regular jobs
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

            # Handle completed pipeline jobs
            if len(run_pipelines) >= prefetching:
                flush_pipelines = {}
                for pipeline_id, (future, pipeline_job) in run_pipelines.items():
                    if not future.done():
                        flush_pipelines[pipeline_id] = (future, pipeline_job)
                        continue
                    pipeline_job.query["ended_at"] = get_now()
                    try:
                        pipeline_job.query["result"] = future.result()
                        pipeline_job.query["status"] = Status.SUCCESS.value
                        self.logger.info(f"Successes pipeline: {pipeline_job.job_id}")
                        self._queue.ttl_pipeline(pipeline_job.job_id, result_ttl)
                    except Exception as e:
                        pipeline_job.query["error"] = "{}\n{}".format(e, traceback.format_exc())
                        pipeline_job.query["status"] = Status.FAILURE.value
                        self.logger.error(f"Failures pipeline: {pipeline_job.job_id}")
                    finally:
                        self._queue.update_pipeline_status(pipeline_job)
                run_pipelines = flush_pipelines

            # Fetch new work if we have capacity
            total_running = len(run_jobs) + len(run_pipelines)
            if total_running < prefetching:
                item = self.pop()
                if item is None:
                    time.sleep(waiting)
                    continue

                # Check if it's a pipeline job
                if isinstance(item, PipelineJob):
                    self.logger.info(f"Started pipeline: {item.job_id} ({len(item)} jobs)")
                    future = self._process_pool.submit(self._execute_pipeline, item)
                    run_pipelines[item.job_id] = (future, item)
                    self._queue.update_pipeline_status(item)
                else:
                    job = item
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

    def pipeline_commit(self, pipeline: 'Pipeline'):
        """
        Commit a pipeline of jobs to the queue.
        The jobs will be executed sequentially, with the output of each job
        becoming the input of the next job.
        """
        from job_hive.pipeline import PipelineJob

        with pipeline:
            pipeline_job = pipeline.pipeline_job
            self._queue.enqueue_pipeline(pipeline_job)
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
        # Backup cleanup mechanism, but __exit__ should be used for guaranteed cleanup
        try:
            if self._process_pool is not None:
                self._process_pool.shutdown(wait=False)
        except Exception:
            # Ignore any errors during cleanup in __del__
            pass

    def __repr__(self):
        return f"<HiveWork queue={self._queue}>"
