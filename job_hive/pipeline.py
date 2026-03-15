# -*- coding: utf-8 -*-
"""
@desc: Pipeline 流水线任务处理
@author: 1nchaos
@time: 2024/03/14
@log: 实现任务流水线，多个任务按顺序执行，上一个任务的输出作为下一个任务的输入
"""

from typing import TYPE_CHECKING, Any, Optional
import uuid

if TYPE_CHECKING:
    from job_hive import Job


class Pipeline:
    """
    任务流水线，将多个任务按顺序串联执行
    上一个任务的返回结果作为下一个任务的入参
    """

    def __init__(self, *args: 'Job') -> None:
        """
        初始化 Pipeline，传入多个 Job 任务
        :param args: 多个 Job 任务，按传入顺序执行
        """
        self._jobs = list(args)
        self._pipeline_id = str(uuid.uuid4())
        self._locked = False
        self._initial_args = None
        self._initial_kwargs = None

    def add_task(self, delay_job: 'Job'):
        """
        添加任务到流水线
        :param delay_job: 延迟执行的任务
        """
        if self._locked:
            raise RuntimeError("Pipeline cannot add task after commit")
        self._jobs.append(delay_job)

    @property
    def jobs(self):
        """获取流水线中的所有任务"""
        return self._jobs

    @property
    def pipeline_id(self):
        """获取流水线 ID"""
        return self._pipeline_id

    @property
    def lock(self):
        """获取锁定状态"""
        return self._locked

    def set_initial_params(self, *args, **kwargs):
        """
        设置第一个任务的初始参数
        :param args: 位置参数
        :param kwargs: 关键字参数
        """
        self._initial_args = args
        self._initial_kwargs = kwargs

    def get_initial_params(self):
        """获取第一个任务的初始参数"""
        return self._initial_args, self._initial_kwargs

    def __enter__(self):
        """上下文管理器入口"""
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器出口"""
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self):
        """返回任务数量"""
        return len(self._jobs)

    def __repr__(self):
        return f"Pipeline(pipeline_id={self._pipeline_id}, jobs={len(self._jobs)})"
