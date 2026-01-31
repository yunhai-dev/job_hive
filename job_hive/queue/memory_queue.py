import time
from typing import Optional, Dict, List
from job_hive.queue.base import BaseQueue
from job_hive.job import Job


class MemoryQueue(BaseQueue):
    """
    内存队列实现，用于测试和开发
    """
    
    def __init__(self, name: str):
        """
        初始化内存队列
        
        Args:
            name: 队列名称
        """
        self._name = name
        self._queue: List[Job] = []
        self._jobs: Dict[str, Job] = {}
    
    def enqueue(self, *args: Job):
        """
        将作业排队到队列中
        
        Args:
            *args: 作业对象或作业对象列表
        """
        for job in args:
            self._queue.append(job)
            self._jobs[job.job_id] = job
    
    def remove(self, job: Job):
        """
        从队列中移除作业
        
        Args:
            job: 作业对象
        """
        if job in self._queue:
            self._queue.remove(job)
        if job.job_id in self._jobs:
            del self._jobs[job.job_id]
    
    def dequeue(self) -> Optional[Job]:
        """
        从队列中取出作业
        
        Returns:
            队列中的第一个作业，如果队列为空则返回None
        """
        if self._queue:
            job = self._queue.pop(0)
            return job
        return None
    
    @property
    def size(self) -> int:
        """
        获取队列中作业数量
        
        Returns:
            队列中的作业数量
        """
        return len(self._queue)
    
    def clear(self):
        """
        清空队列
        """
        self._queue.clear()
        self._jobs.clear()
    
    def is_empty(self) -> bool:
        """
        判断队列是否为空
        
        Returns:
            如果队列为空返回True，否则返回False
        """
        return len(self._queue) == 0
    
    def update_status(self, job: Job):
        """
        更新队列中作业的状态
        
        Args:
            job: 作业对象
        """
        if job.job_id in self._jobs:
            self._jobs[job.job_id] = job
    
    def get_job(self, job_id: str) -> Optional[Job]:
        """
        获取队列中作业
        
        Args:
            job_id: 作业ID
            
        Returns:
            作业对象，如果不存在则返回None
        """
        return self._jobs.get(job_id)
    
    def ttl(self, job_id: str, ttl: int):
        """
        设置队列中作业的过期时间
        
        Args:
            job_id: 作业ID
            ttl: 过期时间（秒）
        """
        # 内存队列实现中，这个功能是可选的
        pass
    
    def close(self):
        """
        关闭队列
        """
        self.clear()