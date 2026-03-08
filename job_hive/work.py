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
    from job_hive import Pipeline


class HiveWork:
    def __init__(self, queue: 'RedisQueue'):
        self.logger: Optional[LiveLogger] = None
        self._queue = queue
        self._process_pool: Optional[ProcessPoolExecutor] = None
        # Store active pipelines for lookup during job execution
        self._active_pipelines: Dict[int, 'Pipeline'] = {}

    def push(self, func, *args, **kwargs) -> str:
        job = Job(func, *args, **kwargs)
        self._queue.enqueue(job)
        return job.job_id

    def pop(self) -> Optional['Job']:
        return self._queue.dequeue()

    def work(self, prefetching: int = 1, waiting: int = 3, concurrent: int = 1, result_ttl: int = 24 * 60 * 60):
        self.logger = LiveLogger()
        self.logger.info(r"""
   $$$$\  $$$$$$\  $$$$$$$\          $$\   $$\ $$$$$$\ $$\    $$\ $$$$$$$$\ 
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
                        
                        # Handle pipeline: enqueue next job if this job is part of a pipeline
                        self._handle_pipeline_completion(job, result)
                        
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

    def _handle_pipeline_completion(self, job: 'Job', result: Any):
        """
        Handle pipeline job completion: if this job is part of a pipeline,
        get the next job and enqueue it with the current result as its input.
        """
        pipeline_id = job.query.get('pipeline_id')
        pipeline_index = job.query.get('pipeline_index')
        
        if pipeline_id is None or pipeline_index is None:
            return
        
        # Look up the pipeline in active pipelines
        pipeline = self._active_pipelines.get(pipeline_id)
        if pipeline is None:
            return
        
        # Get the next job in the pipeline
        next_job = pipeline.get_next_job(pipeline_index, result)
        
        if next_job is not None:
            # Enqueue the next job
            self._queue.enqueue(next_job)
            self.logger.info(f"Pipeline enqueued next job: {next_job.job_id} (index {pipeline_index + 1})")
        else:
            # Pipeline is complete, remove from active pipelines
            del self._active_pipelines[pipeline_id]
            self.logger.info(f"Pipeline {pipeline_id} completed successfully")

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
        
        Only the first job is enqueued initially. When it completes,
        the next job is automatically enqueued with the previous result.
        
        Args:
            pipeline: The Pipeline instance containing the jobs
            *args: Initial arguments for the first job
            **kwargs: Initial keyword arguments for the first job
            
        Returns:
            The Pipeline instance
        """
        with pipeline:
            # Set initial parameters for the first job
            pipeline.set_initial_params(*args, **kwargs)
            
            # Prepare and get the first job
            first_job = pipeline.prepare_first_job()
            
            if first_job is None:
                raise ValueError("Pipeline has no jobs")
            
            # Register the pipeline as active
            self._active_pipelines[id(pipeline)] = pipeline
            
            # Enqueue only the first job
            self._queue.enqueue(first_job)
            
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
