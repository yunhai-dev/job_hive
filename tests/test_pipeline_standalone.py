# -*- coding: utf-8 -*-
"""
Pipeline 功能独立测试（不依赖 job_hive 其他模块）
"""

import sys
import os
import uuid
from typing import TYPE_CHECKING

# 直接内联 Pipeline 类定义进行测试


class Pipeline:
    """
    任务流水线，将多个任务按顺序串联执行
    上一个任务的返回结果作为下一个任务的入参
    """

    def __init__(self, *args) -> None:
        """
        初始化 Pipeline，传入多个 Job 任务
        :param args: 多个 Job 任务，按传入顺序执行
        """
        self._jobs = list(args)
        self._pipeline_id = str(uuid.uuid4())
        self._locked = False
        self._initial_args = None
        self._initial_kwargs = None

    def add_task(self, delay_job):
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


class MockJob:
    """模拟 Job 类用于测试"""
    def __init__(self, func, *args, **kwargs):
        self.func = func
        self._args = args
        self._kwargs = kwargs
        self.job_id = f"mock_{id(self)}"
    
    def __repr__(self):
        return f"MockJob({self.func.__name__ if hasattr(self.func, '__name__') else self.func})"


def test_pipeline_basic():
    """测试 Pipeline 基本功能"""
    print("=== 测试 Pipeline 基本功能 ===")
    
    job1 = MockJob(lambda x: x + 1, 5)
    job2 = MockJob(lambda x: x * 2, 0)
    job3 = MockJob(lambda x: f"结果: {x}", "")
    
    pipeline = Pipeline(job1, job2, job3)
    
    print(f"Pipeline ID: {pipeline.pipeline_id}")
    print(f"任务数量: {len(pipeline)}")
    print(f"任务列表: {pipeline.jobs}")
    
    pipeline.set_initial_params(10)
    args, kwargs = pipeline.get_initial_params()
    print(f"初始参数: args={args}, kwargs={kwargs}")
    
    assert len(pipeline) == 3
    assert pipeline.pipeline_id is not None
    assert args == (10,)
    
    print("✓ Pipeline 基本功能测试通过\n")


def test_pipeline_context_manager():
    """测试 Pipeline 上下文管理器"""
    print("=== 测试 Pipeline 上下文管理器 ===")
    
    job1 = MockJob(lambda x: x + 1, 0)
    job2 = MockJob(lambda x: x * 2, 0)
    
    pipeline = Pipeline(job1, job2)
    
    print(f"提交前锁定状态: {pipeline.lock}")
    assert pipeline.lock == False
    
    with pipeline:
        print("Pipeline 已提交")
    
    print(f"提交后锁定状态: {pipeline.lock}")
    assert pipeline.lock == True
    
    try:
        with pipeline:
            print("不应该执行到这里")
        assert False, "应该抛出 RuntimeError"
    except RuntimeError as e:
        print(f"重复提交抛出异常: {e}")
    
    print("✓ Pipeline 上下文管理器测试通过\n")


def test_pipeline_add_task():
    """测试 Pipeline 添加任务"""
    print("=== 测试 Pipeline 添加任务 ===")
    
    job1 = MockJob(lambda x: x + 1, 0)
    job2 = MockJob(lambda x: x * 2, 0)
    job3 = MockJob(lambda x: x - 5, 0)
    
    pipeline = Pipeline(job1, job2)
    print(f"初始任务数量: {len(pipeline)}")
    assert len(pipeline) == 2
    
    pipeline.add_task(job3)
    print(f"添加任务后数量: {len(pipeline)}")
    assert len(pipeline) == 3
    
    with pipeline:
        pass
    
    try:
        pipeline.add_task(MockJob(lambda x: x, 0))
        assert False, "应该抛出 RuntimeError"
    except RuntimeError as e:
        print(f"锁定后添加任务抛出异常: {e}")
    
    print("✓ Pipeline 添加任务测试通过\n")


def test_pipeline_repr():
    """测试 Pipeline 字符串表示"""
    print("=== 测试 Pipeline 字符串表示 ===")
    
    job1 = MockJob(lambda x: x, 0)
    job2 = MockJob(lambda x: x, 0)
    
    pipeline = Pipeline(job1, job2)
    
    repr_str = repr(pipeline)
    print(f"Pipeline repr: {repr_str}")
    
    assert "Pipeline" in repr_str
    assert "pipeline_id" in repr_str
    assert "jobs=2" in repr_str
    
    print("✓ Pipeline 字符串表示测试通过\n")


def test_pipeline_empty():
    """测试空 Pipeline"""
    print("=== 测试空 Pipeline ===")
    
    pipeline = Pipeline()
    
    print(f"空 Pipeline 任务数: {len(pipeline)}")
    assert len(pipeline) == 0
    
    job = MockJob(lambda x: x, 0)
    pipeline.add_task(job)
    
    print(f"添加任务后数量: {len(pipeline)}")
    assert len(pipeline) == 1
    
    print("✓ 空 Pipeline 测试通过\n")


if __name__ == '__main__':
    print("\n" + "="*50)
    print("开始测试 Pipeline 功能")
    print("="*50 + "\n")
    
    test_pipeline_basic()
    test_pipeline_context_manager()
    test_pipeline_add_task()
    test_pipeline_repr()
    test_pipeline_empty()
    
    print("="*50)
    print("所有测试完成！")
    print("="*50 + "\n")
