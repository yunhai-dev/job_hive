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

    @staticmethod
    def _execute_job_func(func_path: str, args: tuple, kwargs: dict) -> any:
        """
        Static method to execute a job function.
        This can be pickled and sent to subprocess.
        """
        func = import_attribute(func_path)
        if hasattr(func, '__wrapped__'):
            func = func.__wrapped__
        return func(*args, **kwargs)

    def _process_job_result(self, job: Job, result: any, result_ttl: int):
        """
        Process job result and handle pipeline chain.
        """
        job.query["ended_at"] = get_now()
        job.query["result"] = str(result)
        job.query["status"] = Status.SUCCESS.value
        self.logger.info(f"Successes job: {job.job_id}")
        self.logger.info(f"[ProcessResult] Job next_job_id: {getattr(job, 'next_job_id', 'NOT_SET')}")
        self.logger.info(f"[ProcessResult] Job pipeline_id: {getattr(job, 'pipeline_id', 'NOT_SET')}")
        self._queue.ttl(job.job_id, result_ttl)
        self._queue.update_status(job)

        # Handle pipeline: pass result to next job
        if job.next_job_id:
            self.logger.info(f"[ProcessResult] Has next_job_id, calling _pass_result_to_next_job")
            self._pass_result_to_next_job(job, result)
        else:
            self.logger.info(f"[ProcessResult] No next_job_id, skipping pipeline handling")

    def _pass_result_to_next_job(self, current_job: Job, result: any):
        """
        Pass current job's result to the next job in pipeline.
        Retrieves the next job from pipeline storage, updates its args with the result,
        and enqueues it.
        """
        self.logger.info(f"[Pipeline] Passing result from {current_job.job_id} to next job {current_job.next_job_id}")

        # Retrieve next job from pipeline storage
        pipeline_key = f"hive:pipeline:{current_job.pipeline_id}:{current_job.next_job_id}"
        next_job_mapping = self._queue.conn.hgetall(pipeline_key)

        if not next_job_mapping:
            self.logger.error(f"[Pipeline] Next job {current_job.next_job_id} not found in pipeline storage")
            return

        # Deserialize the job - transform like RedisQueue does
        from job_hive.utils import as_string

        job_decode_mapping = {}
        for key, value in next_job_mapping.items():
            key = as_string(key)
            job_decode_mapping[key] = pickle.loads(value) if key in {'args', 'kwargs', 'result',
                                                                     'error'} else as_string(value)

        next_job = Job._loads(job_decode_mapping)

        self.logger.info(f"[Pipeline] Next job retrieved: {next_job.job_id}")
        self.logger.info(f"[Pipeline] Next job is_pipeline_task: {getattr(next_job, '_is_pipeline_task', 'NOT_SET')}")
        self.logger.info(f"[Pipeline] Next job original args: {next_job._args}")
        self.logger.info(f"[Pipeline] Result to pass: {result} (type: {type(result)})")

        # Update next job's args with current result
        original_args = list(next_job._args)

        if getattr(next_job, '_is_pipeline_task', False):
            # Pipeline task: prepend result as first arg, keep original args as subsequent args
            new_args = (result,) + tuple(original_args)
            self.logger.info(f"[Pipeline] Pipeline task mode: prepending result to args")
        else:
            # Non-pipeline task: replace first arg with result, keep rest
            if len(original_args) == 0:
                new_args = (result,)
                self.logger.info(f"[Pipeline] Non-pipeline task mode: no original args, using result only")
            else:
                new_args = (result,) + tuple(original_args[1:]) if len(original_args) > 1 else (result,)
                self.logger.info(f"[Pipeline] Non-pipeline task mode: replacing first arg with result")

        next_job._args = new_args
        self.logger.info(f"[Pipeline] New args set: {new_args}")

        # Enqueue the next job with updated args
        self._queue.enqueue(next_job)
        self.logger.info(
            f"[Pipeline] Successfully enqueued next job {next_job.job_id} with result from {current_job.job_id}")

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
            self.logger.info(f"[WorkLoop] run_jobs count: {len(run_jobs)}, prefetching: {prefetching}")

            # Process completed jobs regardless of prefetching count
            flush_jobs = {}
            has_completed = False
            for job_id, (future, job) in list(run_jobs.items()):
                if not future.done():
                    flush_jobs[job_id] = (future, job)
                    continue
                has_completed = True
                self.logger.info(f"[WorkLoop] Job {job_id} is done, processing result")
                try:
                    result = future.result()
                    self.logger.info(f"[WorkLoop] Job {job_id} result: {result}")
                    self._process_job_result(job, result, result_ttl)
                except Exception as e:
                    self.logger.error(f"[WorkLoop] Job {job_id} failed: {e}")
                    job.query["ended_at"] = get_now()
                    error_msg = "{}\n{}".format(e, traceback.format_exc())
                    job.query["error"] = error_msg
                    job.query["status"] = Status.FAILURE.value
                    self.logger.error(f"Failures job: {job.job_id}")
                    self.logger.error(f"Error details: {error_msg}")
                    self._queue.update_status(job)
            run_jobs = flush_jobs

            # Only fetch new jobs if we have room
            if len(run_jobs) < prefetching:
                job = self.pop()
                if job is None:
                    time.sleep(waiting)
                    continue
                self.logger.info(f"Started job: {job.job_id}")
                self.logger.info(f"Job details - func: {job.func}, args: {job._args}, kwargs: {job._kwargs}")
                self.logger.info(f"Job is_pipeline_task: {getattr(job, '_is_pipeline_task', 'NOT_SET')}")
                self.logger.info(f"Job next_job_id: {getattr(job, 'next_job_id', 'NOT_SET')}")
                self.logger.info(f"Job pipeline_id: {getattr(job, 'pipeline_id', 'NOT_SET')}")
                future = self._process_pool.submit(self._execute_job_func, job.func, job._args, job._kwargs)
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
            def wrapper(*args, _is_pipeline_task=False, **kwargs) -> 'Job':
                job = Job(func, *args, **kwargs)
                # Mark if this is a pipeline task (will receive previous result as first arg)
                job._is_pipeline_task = _is_pipeline_task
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
        Only the first job is enqueued initially.
        Subsequent jobs are enqueued after the previous job completes.
        """
        with pipeline:
            # Only enqueue the first job
            # Subsequent jobs will be enqueued after previous job completes
            if pipeline.jobs:
                self._queue.enqueue(pipeline.jobs[0])
                # Store remaining jobs in Redis for later retrieval
                for i, job in enumerate(pipeline.jobs[1:], 1):
                    # Store each job in its own hash key
                    self._queue.conn.hset(
                        name=f"hive:pipeline:{pipeline.pipeline_id}:{job.job_id}",
                        mapping=job.dumps()
                    )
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
