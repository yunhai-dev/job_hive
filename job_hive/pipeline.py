import uuid
import pickle
from typing import TYPE_CHECKING, Any, Callable, List, Optional

from job_hive.job import Job
from job_hive.utils import get_now, import_attribute

if TYPE_CHECKING:
    from job_hive.queue import RedisQueue


class Pipeline:
    """
    表示一个任务管道，多个任务将按顺序依次执行，
    上一个任务的输出作为下一个任务的输入。
    
    注意：Pipeline中的任务是同步执行的，不是异步的。
    如果需要异步执行，请使用HiveWork.pipeline_commit()方法。
    """

    def __init__(self, *args: 'Job') -> None:
        """
        初始化Pipeline，传入多个Job对象作为管道中的任务。
        
        Args:
            *args: Job对象列表，将按传入顺序依次执行
        """
        self._pipeline_id = str(uuid.uuid4())
        self._tasks = list(args)
        self._locked = False
        self._result = None
        self._status = "pending"
        self._created_at = get_now()
        self._started_at: Optional[str] = None
        self._ended_at: Optional[str] = None
        self._error: Optional[str] = None

    def add_task(self, task: 'Job') -> None:
        """
        向管道中添加一个新任务。
        
        Args:
            task: 要添加的Job对象
        """
        if self._locked:
            raise RuntimeError("Cannot add task to a locked pipeline")
        self._tasks.append(task)

    def execute(self, initial_args: tuple = (), initial_kwargs: dict = None) -> Any:
        """
        执行管道中的所有任务。
        
        注意：这个方法是同步执行，直接调用函数而不是通过队列。
        
        Args:
            initial_args: 第一个任务的初始位置参数
            initial_kwargs: 第一个任务的初始关键字参数
            
        Returns:
            最后一个任务的执行结果
        """
        if self._locked:
            raise RuntimeError("Pipeline has already been executed")
        
        self._locked = True
        self._status = "running"
        self._started_at = get_now()
        
        if initial_kwargs is None:
            initial_kwargs = {}
            
        current_args = initial_args
        current_kwargs = initial_kwargs
        
        try:
            for i, task in enumerate(self._tasks):
                # 更新任务的参数（除了第一个任务）
                if i > 0:
                    # 上一个任务的结果作为当前任务的第一个参数
                    if isinstance(self._result, tuple):
                        current_args = self._result
                        current_kwargs = {}
                    else:
                        current_args = (self._result,)
                        current_kwargs = {}
                else:
                    # 对于第一个任务，使用Job对象中存储的参数，如果没有则使用execute方法的参数
                    if task._args or task._kwargs:
                        current_args = task._args
                        current_kwargs = task._kwargs
                
                # 直接执行任务函数，而不是通过队列
                func = import_attribute(task.func)
                if hasattr(func, '__wrapped__'):
                    func = func.__wrapped__
                
                # 执行任务
                self._result = func(*current_args, **current_kwargs)
            
            self._status = "success"
            self._ended_at = get_now()
            return self._result
            
        except Exception as e:
            self._status = "failure"
            self._error = str(e)
            self._ended_at = get_now()
            raise

    @property
    def tasks(self) -> List['Job']:
        """获取管道中的所有任务"""
        return self._tasks

    @property
    def pipeline_id(self) -> str:
        """获取管道ID"""
        return self._pipeline_id

    @property
    def status(self) -> str:
        """获取管道状态"""
        return self._status

    @property
    def result(self) -> Any:
        """获取管道执行结果"""
        return self._result

    @property
    def error(self) -> Optional[str]:
        """获取错误信息"""
        return self._error

    @property
    def created_at(self) -> str:
        """获取创建时间"""
        return self._created_at

    @property
    def started_at(self) -> Optional[str]:
        """获取开始执行时间"""
        return self._started_at

    @property
    def ended_at(self) -> Optional[str]:
        """获取结束执行时间"""
        return self._ended_at

    def to_job(self, *args, **kwargs) -> 'Job':
        """
        将Pipeline转换为单个Job，以便可以在队列中执行。
        
        Args:
            *args: 第一个任务的初始位置参数
            **kwargs: 第一个任务的初始关键字参数
            
        Returns:
            包含Pipeline执行逻辑的Job对象
        """
        # 序列化pipeline数据
        pipeline_data = {
            'tasks': [(task.func, task._args, task._kwargs) for task in self._tasks],
            'initial_args': args,
            'initial_kwargs': kwargs
        }
        
        # 创建一个函数，该函数将执行pipeline
        def pipeline_executor():
            # 反序列化pipeline数据
            tasks = []
            for func_path, func_args, func_kwargs in pipeline_data['tasks']:
                func = import_attribute(func_path)
                tasks.append(Job(func, *func_args, **func_kwargs))
            
            # 执行pipeline
            current_args = pipeline_data['initial_args']
            current_kwargs = pipeline_data['initial_kwargs']
            result = None
            
            for i, task in enumerate(tasks):
                # 更新任务的参数（除了第一个任务）
                if i > 0:
                    # 上一个任务的结果作为当前任务的第一个参数
                    if isinstance(result, tuple):
                        current_args = result
                        current_kwargs = {}
                    else:
                        current_args = (result,)
                        current_kwargs = {}
                else:
                    # 对于第一个任务，使用Job对象中存储的参数，如果没有则使用pipeline_data中的参数
                    if task._args or task._kwargs:
                        current_args = task._args
                        current_kwargs = task._kwargs
                
                # 直接执行任务函数，而不是通过队列
                func = import_attribute(task.func)
                if hasattr(func, '__wrapped__'):
                    func = func.__wrapped__
                
                # 执行任务
                result = func(*current_args, **current_kwargs)
            
            return result
        
        # 使用创建的函数创建Job
        return Job(pipeline_executor)

    def __len__(self) -> int:
        """返回管道中的任务数量"""
        return len(self._tasks)

    def __repr__(self) -> str:
        return f"Pipeline(id={self._pipeline_id}, tasks={len(self._tasks)}, status={self._status})"


class DistributedPipeline:
    """
    分布式Pipeline，用于在分布式环境中执行任务序列。
    每个任务都会被提交到队列中异步执行，并等待其完成后将结果传递给下一个任务。
    """

    def __init__(self, *args: 'Job') -> None:
        """
        初始化DistributedPipeline，传入多个Job对象作为管道中的任务。
        
        Args:
            *args: Job对象列表，将按传入顺序依次执行
        """
        self._pipeline_id = str(uuid.uuid4())
        self._tasks = list(args)
        self._result = None
        self._status = "pending"
        self._created_at = get_now()
        self._started_at: Optional[str] = None
        self._ended_at: Optional[str] = None
        self._error: Optional[str] = None

    @property
    def pipeline_id(self) -> str:
        """获取管道ID"""
        return self._pipeline_id

    @property
    def status(self) -> str:
        """获取管道状态"""
        return self._status

    @property
    def result(self) -> Any:
        """获取管道执行结果"""
        return self._result

    @property
    def error(self) -> Optional[str]:
        """获取错误信息"""
        return self._error

    @property
    def created_at(self) -> str:
        """获取创建时间"""
        return self._created_at

    @property
    def started_at(self) -> Optional[str]:
        """获取开始执行时间"""
        return self._started_at

    @property
    def ended_at(self) -> Optional[str]:
        """获取结束执行时间"""
        return self._ended_at

    def execute_with_worker(self, worker: 'HiveWork', initial_args: tuple = (), initial_kwargs: dict = None) -> Any:
        """
        使用worker执行管道中的所有任务。
        
        每个任务都会被提交到队列中异步执行，并等待其完成后将结果传递给下一个任务。
        
        Args:
            worker: HiveWork实例，用于提交和等待任务
            initial_args: 第一个任务的初始位置参数
            initial_kwargs: 第一个任务的初始关键字参数
            
        Returns:
            最后一个任务的执行结果
        """
        if self._status == "running":
            raise RuntimeError("Pipeline is already running")
        
        self._status = "running"
        self._started_at = get_now()
        
        if initial_kwargs is None:
            initial_kwargs = {}
            
        current_args = initial_args
        current_kwargs = initial_kwargs
        
        try:
            for i, task in enumerate(self._tasks):
                # 更新任务的参数（除了第一个任务）
                if i > 0:
                    # 上一个任务的结果作为当前任务的第一个参数
                    if isinstance(self._result, tuple):
                        current_args = self._result
                        current_kwargs = {}
                    else:
                        current_args = (self._result,)
                        current_kwargs = {}
                else:
                    # 对于第一个任务，使用Job对象中存储的参数，如果没有则使用execute方法的参数
                    if task._args or task._kwargs:
                        current_args = task._args
                        current_kwargs = task._kwargs
                
                # 创建新的Job对象，使用当前参数
                func = import_attribute(task.func)
                new_task = Job(func, *current_args, **current_kwargs)
                
                # 提交任务到队列
                job_id = worker.push(func, *current_args, **current_kwargs)
                
                # 等待任务完成
                completed_job = worker.wait(job_id)
                
                if completed_job is None:
                    raise RuntimeError(f"Job {job_id} not found")
                
                if completed_job.status.value == "failure":
                    raise RuntimeError(f"Job {job_id} failed: {completed_job.error}")
                
                # 获取任务结果
                self._result = completed_job.result
            
            self._status = "success"
            self._ended_at = get_now()
            return self._result
            
        except Exception as e:
            self._status = "failure"
            self._error = str(e)
            self._ended_at = get_now()
            raise

    def __len__(self) -> int:
        """返回管道中的任务数量"""
        return len(self._tasks)

    def __repr__(self) -> str:
        return f"DistributedPipeline(id={self._pipeline_id}, tasks={len(self._tasks)}, status={self._status})"