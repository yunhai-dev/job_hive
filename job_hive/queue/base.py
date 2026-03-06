from abc import ABCMeta, abstractmethod
from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    from job_hive.job import Job
    from job_hive.pipeline import Pipeline


class BaseQueue(metaclass=ABCMeta):

    @abstractmethod
    def enqueue(self, *args: 'Job'):
        """
        将作业排队到队列中

        :param args: 作业对象或作业对象列表
        :return:
        """
        pass

    @abstractmethod
    def remove(self, job: 'Job'):
        """
        从队列中移除作业

        :param job: 作业对象
        :return:
        """
        pass

    @abstractmethod
    def dequeue(self) -> Optional['Job']:
        """
        从队列中取出作业

        :return:
        """
        pass

    @property
    @abstractmethod
    def size(self) -> int:
        """
        获取队列中作业数量

        :return:
        """
        pass

    @abstractmethod
    def clear(self):
        """
        清空队列

        :return:
        """
        pass

    @abstractmethod
    def is_empty(self) -> bool:
        """
        判断队列是否为空

        :return:
        """
        pass

    @abstractmethod
    def update_status(self, job: 'Job'):
        """
        更新队列中作业的状态

        :return:
        """
        pass

    @abstractmethod
    def get_job(self, job_id: str) -> Optional['Job']:
        """
        获取队列中作业

        :param job_id:
        :return:
        """
        pass

    @abstractmethod
    def ttl(self, job_id: str, ttl: int):
        """
        设置队列中作业的过期时间

        :param job_id:
        :param ttl:
        :return:
        """
        pass

    @abstractmethod
    def close(self):
        """
        关闭队列

        :return:
        """
        pass

    @abstractmethod
    def save_pipeline(self, pipeline: 'Pipeline'):
        """
        保存 pipeline 信息到队列

        :param pipeline: Pipeline 对象
        :return:
        """
        pass

    @abstractmethod
    def get_pipeline(self, pipeline_id: str) -> Optional[dict]:
        """
        获取 pipeline 信息

        :param pipeline_id: Pipeline ID
        :return: Pipeline 数据字典
        """
        pass

    @abstractmethod
    def update_pipeline(self, pipeline_id: str, pipeline_data: dict):
        """
        更新 pipeline 信息

        :param pipeline_id: Pipeline ID
        :param pipeline_data: Pipeline 数据字典
        :return:
        """
        pass

    @abstractmethod
    def set_job_pipeline_mapping(self, job_id: str, pipeline_id: str):
        """
        设置 job 到 pipeline 的映射

        :param job_id: Job ID
        :param pipeline_id: Pipeline ID
        :return:
        """
        pass

    @abstractmethod
    def get_pipeline_id_for_job(self, job_id: str) -> Optional[str]:
        """
        获取 job 所属的 pipeline ID

        :param job_id: Job ID
        :return: Pipeline ID 或 None
        """
        pass
