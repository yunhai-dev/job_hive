import time
import traceback
from concurrent.futures import ProcessPoolExecutor
from functools import wraps
from typing import TYPE_CHECKING, Optional, Any

from job_hive.core import Status
from job_hive.job import Job
from job_hive.logger import LiveLogger
from job_hive.utils import get_now, import_attribute
from job_hive.pipeline_store import PipelineStore

if TYPE_CHECKING:
    from job_hive.queue import RedisQueue
    from job_hive import Group
    from job_hive.pipeline import Pipeline


class HiveWork:
    """
    HiveWork - 分布式任务工作器
    
    职责：
    1. 管理 Job 队列（通过 Queue）
    2. 管理 Pipeline 存储（通过 PipelineStore）
    3. 调度和执行任务
    """
    
    def __init__(self, queue: 'RedisQueue', pipeline_store: Optional[PipelineStore] = None):
        self.logger: Optional[LiveLogger] = None
        self._queue = queue
        self._pipeline_store = pipeline_store
        self._process_pool: Optional[ProcessPoolExecutor] = None

    def push(self, func, *args, **kwargs) -> str:
        """推送单个任务到队列"""
        job = Job(func, *args, **kwargs)
        self._queue.enqueue(job)
        return job.job_id

    def pop(self) -> Optional['Job']:
        """从队列获取任务"""
        return self._queue.dequeue()

    def work(self, prefetching: int = 1, waiting: int = 3, concurrent: int = 1, result_ttl: int = 24 * 60 * 60):
        """
        启动工作器，持续处理队列中的任务
        
        :param prefetching: 预取任务数
        :param waiting: 队列为空时的等待时间（秒）
        :param concurrent: 并发工作进程数
        :param result_ttl: 结果保存时间（秒）
        """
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
                        if pipeline_id and self._pipeline_store:
                            self._handle_pipeline_next(pipeline_id, result, result_ttl)
                    except Exception as e:
                        job.query["error"] = "{}\n{}".format(e, traceback.format_exc())
                        job.query["status"] = Status.FAILURE.value
                        self.logger.error(f"Failures job: {job.job_id}")
                        # Mark pipeline as failed if this job was part of one
                        if pipeline_id and self._pipeline_store:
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
                if pipeline_id and self._pipeline_store:
                    job = self._prepare_pipeline_job(job, pipeline_id)
                    self._queue.update_status(job)
                
                self.logger.info(f"Started job: {job.job_id}")
                future = self._process_pool.submit(job)
                run_jobs[job.job_id] = (future, job, pipeline_id)
                self._queue.update_status(job)

    def _get_pipeline_id_for_job(self, job_id: str) -> Optional[str]:
        """
        获取 Job 所属的 Pipeline ID
        
        :param job_id: Job ID
        :return: Pipeline ID 或 None
        """
        if self._pipeline_store:
            return self._pipeline_store.get_pipeline_id_by_job(job_id)
        return None

    def _prepare_pipeline_job(self, job: 'Job', pipeline_id: str) -> 'Job':
        """
        准备 Pipeline 任务，设置输入参数
        
        第一个任务使用 initial_input，后续任务使用上一个任务的结果
        
        :param job: Job 对象
        :param pipeline_id: Pipeline ID
        :return: 准备好的 Job
        """
        if not self._pipeline_store:
            return job
            
        pipeline_data = self._pipeline_store.get(pipeline_id)
        if pipeline_data:
            import pickle
            import ast
            
            job_ids = pipeline_data.get("jobs", [])
            
            # 找到当前 Job 在 Pipeline 中的索引
            try:
                job_index = job_ids.index(job.job_id)
            except ValueError:
                return job
            
            # 获取输入值
            if job_index == 0:
                # 第一个任务使用 initial_input
                input_value = pickle.loads(pipeline_data.get("initial_input", b'')) if pipeline_data.get("initial_input") else None
            else:
                # 后续任务使用上一个任务的结果
                prev_job_id = job_ids[job_index - 1]
                prev_job = self._queue.get_job(prev_job_id)
                if prev_job:
                    result = prev_job.result
                    # 尝试将结果转换回原始类型
                    if isinstance(result, str):
                        try:
                            input_value = ast.literal_eval(result)
                        except (ValueError, SyntaxError):
                            input_value = result
                    else:
                        input_value = result
                else:
                    input_value = None
            
            # 更新 Job 的参数
            if job._args:
                new_args = (input_value,) + job._args[1:]
                job._args = new_args
            else:
                job._args = (input_value,)
        
        return job

    def _handle_pipeline_next(self, pipeline_id: str, result: Any, result_ttl: int):
        """
        处理 Pipeline 的下一步
        
        更新 Pipeline 状态，如果是最后一个任务则设置最终结果
        
        :param pipeline_id: Pipeline ID
        :param result: 当前任务的结果
        :param result_ttl: 结果保存时间
        """
        if not self._pipeline_store:
            return
            
        pipeline_data = self._pipeline_store.get(pipeline_id)
        if not pipeline_data:
            return
        
        import pickle
        current_index = pipeline_data.get("current_index", 0)
        job_ids = pipeline_data.get("jobs", [])
        
        # 移动到下一个索引
        current_index += 1
        pipeline_data["current_index"] = current_index
        
        if current_index >= len(job_ids):
            # Pipeline 完成
            pipeline_data["status"] = Status.SUCCESS.value
            pipeline_data["result"] = pickle.dumps(result)
            if self.logger:
                self.logger.info(f"Pipeline {pipeline_id} completed with result: {result}")
        
        self._pipeline_store.update(pipeline_id, pipeline_data)

    def _mark_pipeline_failed(self, pipeline_id: str, error: str):
        """
        标记 Pipeline 为失败状态
        
        :param pipeline_id: Pipeline ID
        :param error: 错误信息
        """
        if not self._pipeline_store:
            return
            
        pipeline_data = self._pipeline_store.get(pipeline_id)
        if pipeline_data:
            pipeline_data["status"] = Status.FAILURE.value
            pipeline_data["error"] = error
            self._pipeline_store.update(pipeline_id, pipeline_data)
            if self.logger:
                self.logger.error(f"Pipeline {pipeline_id} failed: {error}")

    def get_job(self, job_id: str) -> Optional['Job']:
        """获取 Job"""
        return self._queue.get_job(job_id)

    def wait(self, job_id: str) -> Optional['Job']:
        """等待 Job 完成"""
        while True:
            job: Job = self.get_job(job_id)
            if job is None: 
                return None
            if job.status in (Status.SUCCESS, Status.FAILURE):
                return job
            time.sleep(5)

    def task(self):
        """任务装饰器 - 立即执行并返回 Job ID"""
        def decorator(func):
            @wraps(func)
            def wrapper(*args, **kwargs) -> str:
                return self.push(func, *args, **kwargs)
            return wrapper
        return decorator

    def delay_task(self):
        """延迟任务装饰器 - 返回 Job 对象，不立即执行"""
        def decorator(func):
            @wraps(func)
            def wrapper(*args, **kwargs) -> 'Job':
                job = Job(func, *args, **kwargs)
                return job
            return wrapper
        return decorator

    def group_commit(self, group: 'Group'):
        """
        提交任务组到队列
        
        :param group: Group 对象
        :return: Group 对象
        """
        with group:
            self._queue.enqueue(*group.jobs)
        return group

    def pipeline_commit(self, pipeline: 'Pipeline', initial_input: Any = None):
        """
        提交 Pipeline 到队列
        
        Pipeline 中的任务会按顺序执行，上一个任务的输出作为下一个任务的输入
        
        :param pipeline: Pipeline 对象
        :param initial_input: 第一个任务的输入
        :return: Pipeline 对象
        """
        if not self._pipeline_store:
            raise RuntimeError("PipelineStore is not configured")
            
        with pipeline:
            # 设置初始输入
            pipeline.set_initial_input(initial_input)
            
            # 存储 Pipeline 元数据
            self._pipeline_store.save(pipeline)
            
            # 将所有任务加入队列
            self._queue.enqueue(*pipeline.jobs)
            
            # 建立 Job 到 Pipeline 的映射
            for job in pipeline.jobs:
                self._pipeline_store.set_job_mapping(job.job_id, pipeline.pipeline_id)
        
        return pipeline

    def get_pipeline(self, pipeline_id: str) -> Optional[dict]:
        """
        获取 Pipeline 信息
        
        :param pipeline_id: Pipeline ID
        :return: Pipeline 数据字典
        """
        if self._pipeline_store:
            return self._pipeline_store.get(pipeline_id)
        return None

    def wait_pipeline(self, pipeline_id: str) -> Optional[dict]:
        """
        等待 Pipeline 完成
        
        :param pipeline_id: Pipeline ID
        :return: Pipeline 数据字典
        """
        if not self._pipeline_store:
            return None
            
        while True:
            pipeline_data = self._pipeline_store.get(pipeline_id)
            if pipeline_data is None:
                return None
            status = pipeline_data.get("status", Status.PENDING.value)
            if status in (Status.SUCCESS.value, Status.FAILURE.value):
                return pipeline_data
            time.sleep(5)

    def __len__(self) -> int:
        """获取队列大小"""
        return self._queue.size

    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器退出"""
        if self._process_pool is None:
            return
        self._process_pool.shutdown()

    def __enter__(self):
        """上下文管理器进入"""
        return self

    def __del__(self):
        """析构函数"""
        if self._process_pool is None:
            return
        self._process_pool.shutdown()

    def __repr__(self):
        return f"<HiveWork queue={self._queue}>"
