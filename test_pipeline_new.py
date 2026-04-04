#!/usr/bin/env python3
"""
测试脚本，用于验证 Pipeline 功能
"""

from job_hive import HiveWork, Pipeline
from job_hive.queue.redis_queue import RedisQueue


def add_one(x):
    """加1操作"""
    result = x + 1
    print(f"add_one({x}) = {result}")
    return result


def multiply_by_two(x):
    """乘以2操作"""
    result = x * 2
    print(f"multiply_by_two({x}) = {result}")
    return result


def subtract_three(x):
    """减3操作"""
    result = x - 3
    print(f"subtract_three({x}) = {result}")
    return result


def square(x):
    """平方操作"""
    result = x * x
    print(f"square({x}) = {result}")
    return result


def main():
    # 创建 Redis 队列
    queue = RedisQueue(name="test_pipeline", host="localhost", port=6379, db=0)
    
    # 清空队列
    queue.clear()
    
    # 创建 HiveWork 实例
    work = HiveWork(queue)
    
    print("=== 测试1: 基本Pipeline功能 ===")
    # 创建延迟任务
    @work.delay_task()
    def task1(x):
        return add_one(x)

    @work.delay_task()
    def task2():
        return multiply_by_two

    @work.delay_task()
    def task3():
        return subtract_three

    # 创建Pipeline: (5 + 1) * 2 - 3 = 9
    pipeline = Pipeline(task1(5), task2(), task3())
    
    print(f"Pipeline创建成功，包含 {len(pipeline)} 个任务")
    
    # 提交Pipeline
    work.pipeline_commit(pipeline)
    print(f"Pipeline已提交，ID: {pipeline.pipeline_job.job_id}")
    
    # 获取并验证Pipeline结果
    print("\n=== 启动worker处理Pipeline ===")
    # 注意：这里只是演示，实际运行需要在另一个进程中启动worker
    # work.work(result_ttl=30)
    

    print("\n=== 测试2: 更复杂的Pipeline ===")
    @work.delay_task()
    def task_a(x):
        return square(x)

    @work.delay_task()
    def task_b():
        return add_one

    @work.delay_task()
    def task_c():
        return multiply_by_two

    # 创建Pipeline: (3^2 + 1) * 2 = 20
    complex_pipeline = Pipeline(task_a(3), task_b(), task_c())
    
    print(f"复杂Pipeline创建成功，包含 {len(complex_pipeline)} 个任务")
    
    # 提交Pipeline
    work.pipeline_commit(complex_pipeline)
    print(f"复杂Pipeline已提交，ID: {complex_pipeline.pipeline_job.job_id}")


    print("\n=== 测试3: Pipeline with Context Manager ===")
    @work.delay_task()
    def start_task(x):
        return x * 2

    @work.delay_task()
    def middle_task():
        return lambda val: val + 10

    @work.delay_task()
    def end_task():
        return lambda val: val // 2

    # 使用上下文管理器
    with Pipeline(start_task(10), middle_task(), end_task()) as pipeline_cm:
        work.pipeline_commit(pipeline_cm)
        print(f"使用上下文管理器的Pipeline已提交，ID: {pipeline_cm.pipeline_job.job_id}")
    
    print("\n=== 所有测试完成 ===")
    print("注意：要实际运行这些Pipeline，请启动worker进程:")
    print("work.work(result_ttl=30)")


if __name__ == "__main__":
    main()