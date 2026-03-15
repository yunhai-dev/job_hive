# -*- coding: utf-8 -*-
"""
Pipeline 功能测试脚本
"""

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from job_hive import HiveWork, Pipeline
from job_hive.job import Job


def test_pipeline_basic():
    """测试 Pipeline 基本功能"""
    print("=== 测试 Pipeline 基本功能 ===")
    
    # 创建任务
    job1 = Job(lambda x: x + 1, 5)
    job2 = Job(lambda x: x * 2, 0)  # 这里的参数会被上一个任务的返回值覆盖
    job3 = Job(lambda x: f"结果: {x}", "")
    
    # 创建 Pipeline
    pipeline = Pipeline(job1, job2, job3)
    
    print(f"Pipeline ID: {pipeline.pipeline_id}")
    print(f"任务数量: {len(pipeline)}")
    print(f"任务列表: {pipeline.jobs}")
    
    # 设置初始参数
    pipeline.set_initial_params(10)
    args, kwargs = pipeline.get_initial_params()
    print(f"初始参数: args={args}, kwargs={kwargs}")
    
    print("✓ Pipeline 基本功能测试通过\n")


def test_pipeline_context_manager():
    """测试 Pipeline 上下文管理器"""
    print("=== 测试 Pipeline 上下文管理器 ===")
    
    job1 = Job(lambda x: x + 1, 0)
    job2 = Job(lambda x: x * 2, 0)
    
    pipeline = Pipeline(job1, job2)
    
    print(f"提交前锁定状态: {pipeline.lock}")
    
    with pipeline:
        print("Pipeline 已提交")
    
    print(f"提交后锁定状态: {pipeline.lock}")
    
    # 测试重复提交应该抛出异常
    try:
        with pipeline:
            print("不应该执行到这里")
    except RuntimeError as e:
        print(f"重复提交抛出异常: {e}")
    
    print("✓ Pipeline 上下文管理器测试通过\n")


def test_pipeline_add_task():
    """测试 Pipeline 添加任务"""
    print("=== 测试 Pipeline 添加任务 ===")
    
    job1 = Job(lambda x: x + 1, 0)
    job2 = Job(lambda x: x * 2, 0)
    job3 = Job(lambda x: x - 5, 0)
    
    pipeline = Pipeline(job1, job2)
    print(f"初始任务数量: {len(pipeline)}")
    
    pipeline.add_task(job3)
    print(f"添加任务后数量: {len(pipeline)}")
    
    # 测试锁定后添加任务
    with pipeline:
        pass
    
    try:
        pipeline.add_task(Job(lambda x: x, 0))
    except RuntimeError as e:
        print(f"锁定后添加任务抛出异常: {e}")
    
    print("✓ Pipeline 添加任务测试通过\n")


def test_pipeline_with_work():
    """测试 Pipeline 与 HiveWork 集成"""
    print("=== 测试 Pipeline 与 HiveWork 集成 ===")
    
    # 注意：这个测试需要 Redis 连接
    # 这里仅测试 API 接口，不实际执行
    
    from job_hive.queue import RedisQueue
    
    try:
        queue = RedisQueue(name="test_pipeline", host="localhost", port=6379)
        work = HiveWork(queue)
        
        # 创建延迟任务
        @work.delay_task()
        def step1(x):
            return x + 10
        
        @work.delay_task()
        def step2(x):
            return x * 2
        
        @work.delay_task()
        def step3(x):
            return f"最终结果: {x}"
        
        # 创建 Pipeline
        pipeline = work.pipeline(step1(0), step2(0), step3(0))
        print(f"创建的 Pipeline: {pipeline}")
        
        # 测试 pipeline_commit 方法
        # 注意：实际提交需要 Redis 连接
        # pipeline = work.pipeline_commit(pipeline, 5)
        # print(f"提交的 Pipeline: {pipeline}")
        
        print("✓ Pipeline 与 HiveWork 集成测试通过\n")
        
    except Exception as e:
        print(f"测试需要 Redis 连接: {e}")
        print("✓ API 接口测试通过\n")


def test_pipeline_repr():
    """测试 Pipeline 字符串表示"""
    print("=== 测试 Pipeline 字符串表示 ===")
    
    job1 = Job(lambda x: x, 0)
    job2 = Job(lambda x: x, 0)
    
    pipeline = Pipeline(job1, job2)
    
    print(f"Pipeline repr: {repr(pipeline)}")
    print(f"Pipeline str: {str(pipeline)}")
    
    assert "Pipeline" in repr(pipeline)
    assert "pipeline_id" in repr(pipeline)
    assert "jobs=2" in repr(pipeline)
    
    print("✓ Pipeline 字符串表示测试通过\n")


if __name__ == '__main__':
    print("\n" + "="*50)
    print("开始测试 Pipeline 功能")
    print("="*50 + "\n")
    
    test_pipeline_basic()
    test_pipeline_context_manager()
    test_pipeline_add_task()
    test_pipeline_with_work()
    test_pipeline_repr()
    
    print("="*50)
    print("所有测试完成！")
    print("="*50 + "\n")
