# -*- coding: utf-8 -*-
"""
Pipeline 功能简化测试（不依赖完整 job_hive 导入）
"""

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

# 直接测试 Pipeline 类
from job_hive.pipeline import Pipeline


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
    
    # 创建模拟任务
    job1 = MockJob(lambda x: x + 1, 5)
    job2 = MockJob(lambda x: x * 2, 0)
    job3 = MockJob(lambda x: f"结果: {x}", "")
    
    # 创建 Pipeline
    pipeline = Pipeline(job1, job2, job3)
    
    print(f"Pipeline ID: {pipeline.pipeline_id}")
    print(f"任务数量: {len(pipeline)}")
    print(f"任务列表: {pipeline.jobs}")
    
    # 设置初始参数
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
    
    # 测试重复提交应该抛出异常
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
    
    # 测试锁定后添加任务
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
    
    # 添加任务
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
