import time
import traceback
from concurrent.futures import ProcessPoolExecutor
from functools import wraps
from typing import TYPE_CHECKING, Optional, Any
import copy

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
                        # 检查是否是 Pipeline 任务
                        if job.pipeline_id is not None:
                            self._handle_pipeline_completion(job)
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

    def pipeline_commit(self, pipeline: 'Pipeline', initial_input: Any = None):
        """
        Commit a pipeline of jobs to the queue.
        The pipeline will execute jobs sequentially, passing the result of one to the next.
        """
        with pipeline:
            pipeline.initial_input = initial_input
            pipeline.store_pipeline_info(self._queue)
            
            # 首先存储所有原始任务模板到 Redis
            for job in pipeline.jobs:
                job.pipeline_id = pipeline.pipeline_id
                # 先保存原始任务（不作为待处理任务，只是模板）
                self._queue.conn.hset(
                    name=f"hive:pipeline:{pipeline.pipeline_id}:job_template:{job.job_id}",
                    mapping=job.dumps()
                )
            
            # 准备第一个任务
            if len(pipeline.jobs) > 0:
                first_job = pipeline.jobs[0]
                # 创建任务副本
                job_copy = copy.deepcopy(first_job)
                job_copy.job_id = str(__import__('uuid').uuid4())  # 生成新的 job_id
                job_copy.pipeline_id = pipeline.pipeline_id
                job_copy.pipeline_step = 0
                job_copy.pipeline_total_steps = len(pipeline.jobs)
                
                # 更新第一个任务的参数
                if hasattr(job_copy, '_args') and job_copy._args:
                    new_args = list(job_copy._args)
                    if new_args and new_args[0] is None:
                        new_args[0] = initial_input
                    job_copy._args = tuple(new_args)
                else:
                    job_copy._args = (initial_input,)
                
                self._queue.enqueue(job_copy)
        
        return pipeline

    def _handle_pipeline_completion(self, job: 'Job'):
        """
        Handle the completion of a job in a pipeline.
        If there is a next step, enqueue it with the result of this job.
        """
        pipeline_id = job.pipeline_id
        current_step = job.pipeline_step
        total_steps = job.pipeline_total_steps
        
        if job.status == Status.FAILURE:
            self.logger.error(f"Pipeline {pipeline_id}: Job failed at step {current_step + 1}/{total_steps}, stopping pipeline")
            return
        
        # 存储当前步骤的结果
        from job_hive.pipeline import Pipeline
        result = job.result
        try:
            result = eval(result)
        except:
            pass
        Pipeline.store_step_result(self._queue, pipeline_id, current_step, result)
        
        # 检查是否还有下一个步骤
        if current_step + 1 < total_steps:
            next_step = current_step + 1
            self.logger.info(f"Pipeline {pipeline_id}: Preparing next step {next_step + 1}/{total_steps}")
            
            # 获取原始 Pipeline 任务列表
            job_ids = Pipeline.get_pipeline_jobs(self._queue, pipeline_id)
            if next_step < len(job_ids):
                # 获取原始任务模板
                original_job_id = job_ids[next_step]
                # 从我们存储的模板中获取原始任务
                job_mapping = self._queue.conn.hgetall(f"hive:pipeline:{pipeline_id}:job_template:{original_job_id}")
                
                if job_mapping:
                    # 反序列化原始任务
                    from job_hive.job import Job
                    original_job = Job._loads(self._queue._transform_job_mapping(job_mapping))
                    
                    # 创建新的任务副本
                    next_job = copy.deepcopy(original_job)
                    next_job.job_id = str(__import__('uuid').uuid4())  # 生成新的 job_id
                    next_job.pipeline_id = pipeline_id
                    next_job.pipeline_step = next_step
                    next_job.pipeline_total_steps = total_steps
                    
                    # 使用上一步的结果更新参数
                    if hasattr(next_job, '_args') and next_job._args:
                        new_args = list(next_job._args)
                        if new_args and new_args[0] is None:
                            new_args[0] = result
                        next_job._args = tuple(new_args)
                    else:
                        next_job._args = (result,)
                    
                    # 入队下一个任务
                    self._queue.enqueue(next_job)
                    self.logger.info(f"Pipeline {pipeline_id}: Enqueued next step {next_step + 1}/{total_steps}")
        else:
            self.logger.info(f"Pipeline {pipeline_id}: All steps completed successfully, final result: {result}")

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
