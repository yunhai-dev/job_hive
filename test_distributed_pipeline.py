#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
测试分布式Pipeline功能
"""

import time
from job_hive import Job, DistributedPipeline, HiveWork
from job_hive.queue import MemoryQueue


def add(a, b):
    """加法函数"""
    print(f"执行加法: {a} + {b}")
    result = a + b
    print(f"加法结果: {result}")
    return result


def multiply(a, b=2):
    """乘法函数"""
    print(f"执行乘法: {a} * {b}")
    result = a * b
    print(f"乘法结果: {result}")
    return result


def power(a):
    """幂函数"""
    print(f"执行幂运算: {a} ^ 2")
    result = a ** 2
    print(f"幂运算结果: {result}")
    return result


def main():
    """主函数，演示分布式Pipeline执行"""
    print("=== 测试分布式Pipeline执行 ===")
    
    # 创建内存队列和工作器（避免Redis依赖）
    queue = MemoryQueue("test_distributed_pipeline")
    worker = HiveWork(queue)
    
    # 创建Job对象
    job1 = Job(add, 5, 3)      # 5 + 3 = 8
    job2 = Job(multiply)       # 8 * 2 = 16
    job3 = Job(power)          # 16 ^ 2 = 256
    
    # 创建DistributedPipeline
    pipeline = DistributedPipeline(job1, job2, job3)
    
    # 执行分布式Pipeline
    print("执行分布式Pipeline...")
    result = worker.execute_distributed_pipeline(pipeline)
    
    print(f"分布式Pipeline执行完成，最终结果: {result}")
    print(f"Pipeline状态: {pipeline.status}")
    print(f"Pipeline开始时间: {pipeline.started_at}")
    print(f"Pipeline结束时间: {pipeline.ended_at}")
    
    # 测试参数传递
    print("\n=== 测试参数传递 ===")
    
    # 创建新的Job对象
    job4 = Job(add)  # 不提供参数，将在执行时提供
    job5 = Job(multiply, 3)  # 提供第二个参数
    
    # 创建新的DistributedPipeline
    pipeline2 = DistributedPipeline(job4, job5)
    
    # 执行分布式Pipeline，提供初始参数
    print("执行分布式Pipeline，提供初始参数...")
    result2 = worker.execute_distributed_pipeline(pipeline2, 10, 5)  # 10 + 5 = 15, 15 * 3 = 45
    
    print(f"分布式Pipeline执行完成，最终结果: {result2}")
    print(f"Pipeline状态: {pipeline2.status}")
    
    print("\n分布式Pipeline功能验证完成！")


if __name__ == "__main__":
    main()