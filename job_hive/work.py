import time
import traceback
from concurrent.futures import ProcessPoolExecutor
from functools import wraps
from typing import TYPE_CHECKING, Optional, Dict, Any

from job_hive.core import Status
from job_hive.job import Job
from job_hive.logger import LiveLogger
from job_hive.utils import get_now

if TYPE_CHECKING:
    from job_hive.queue import RedisQueue
    from job_hive import Group
    from job_hive.pipeline import Pipeline


class HiveWork:
    def __init__(self, queue: 'RedisQueue'):
        self.logger: Optional[LiveLogger] = None
        self._queue = queue
        self._process_pool: Optional[ProcessPoolExecutor] = None
        # Store pipeline intermediate results: {pipeline_id: {job_index: result}}
        self._pipeline_results: Dict[str, Dict[int, Any]] = {}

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
                        result = future.result()
                        job.query["result"] = str(result)
                        job.query["status"] = Status.SUCCESS.value
                        self.logger.info(f"Successes job: {job.job_id}")
                        self._queue.ttl(job.job_id, result_ttl)
                        # Handle pipeline result passing
                        self._handle_pipeline_success(job, result)
                    except Exception as e:
                        job.query["error"] = "{}\n{}".format(e, traceback.format_exc())
                        job.query["status"] = Status.FAILURE.value
                        self.logger.error(f"Failures job: {job.job_id}")
                        # Handle pipeline failure
                        self._handle_pipeline_failure(job)
                    finally:
                        self._queue.update_status(job)
                run_jobs = flush_jobs
            else:
                job = self.pop()
                if job is None:
                    time.sleep(waiting)
                    continue
                # Check if this is a pipeline job that needs previous result
                if not self._prepare_pipeline_job(job):
                    # If pipeline job is not ready (waiting for previous job), skip for now
                    time.sleep(0.1)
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

    def pipeline_commit(self, pipeline: 'Pipeline'):
        """
        Commit a pipeline of jobs to the queue.
        Jobs in the pipeline will be executed sequentially,
        with each job's output passed as input to the next job.
        """
        with pipeline:
            self._queue.enqueue(*pipeline.jobs)
        return pipeline

    def _prepare_pipeline_job(self, job: 'Job') -> bool:
        """
        Prepare a pipeline job for execution.
        If the job is part of a pipeline and is not the first job,
        it will wait for the previous job to complete and use its result as input.

        Args:
            job: The job to prepare

        Returns:
            True if the job is ready to execute, False if it needs to wait
        """
        if not job.is_pipeline_job:
            return True

        # First job in pipeline doesn't need previous result
        if job.pipeline_index == 0:
            return True

        # Check if previous job has completed
        pipeline_id = job.pipeline_id
        prev_index = job.pipeline_index - 1

        if pipeline_id not in self._pipeline_results:
            return False

        if prev_index not in self._pipeline_results[pipeline_id]:
            return False

        # Get previous result and set as current job's input
        prev_result = self._pipeline_results[pipeline_id][prev_index]
        job._args = (prev_result,)
        return True

    def _handle_pipeline_success(self, job: 'Job', result: Any):
        """
        Handle successful completion of a pipeline job.
        Store the result for the next job in the pipeline.

        Args:
            job: The completed job
            result: The job's result
        """
        if not job.is_pipeline_job:
            return

        pipeline_id = job.pipeline_id
        job_index = job.pipeline_index

        if pipeline_id not in self._pipeline_results:
            self._pipeline_results[pipeline_id] = {}

        self._pipeline_results[pipeline_id][job_index] = result

        # Cleanup if this is the last job in the pipeline
        if job_index == job.pipeline_total - 1:
            if pipeline_id in self._pipeline_results:
                del self._pipeline_results[pipeline_id]

    def _handle_pipeline_failure(self, job: 'Job'):
        """
        Handle failure of a pipeline job.
        Clean up any stored results for this pipeline.

        Args:
            job: The failed job
        """
        if not job.is_pipeline_job:
            return

        pipeline_id = job.pipeline_id
        if pipeline_id in self._pipeline_results:
            del self._pipeline_results[pipeline_id]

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
