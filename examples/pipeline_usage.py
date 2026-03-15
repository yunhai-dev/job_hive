# -*- coding: utf-8 -*-
"""
Pipeline 功能使用示例

Pipeline 是 job_hive 的任务流水线功能，可以将多个任务按顺序串联执行。
"""

from job_hive import HiveWork, Pipeline
from job_hive.queue import RedisQueue


def example_basic_usage():
    """
    基本 Pipeline 使用示例
    """
    print("=== Pipeline 基本使用示例 ===")
    
    queue = RedisQueue(
        name="pipeline_queue",
        host="localhost",
        port=6379
    )
    
    with HiveWork(queue) as work:
        
        # 定义任务函数
        @work.delay_task()
        def add(x):
            """加法任务"""
            print(f"执行 add({x})")
            return x + 10
        
        @work.delay_task()
        def multiply(x):
            """乘法任务"""
            print(f"执行 multiply({x})")
            return x * 2
        
        @work.delay_task()
        def format_result(x):
            """格式化结果任务"""
            print(f"执行 format_result({x})")
            return f"最终结果: {x}"
        
        # 创建 Pipeline：任务按顺序执行
        # 注意：Pipeline 类本身负责组织任务顺序，实际执行时需要手动处理结果传递
        pipeline = Pipeline(
            add(5),      # 第一个任务
            multiply(0), # 第二个任务（参数会被第一个任务的返回值替换）
            format_result("") # 第三个任务（参数会被第二个任务的返回值替换）
        )
        
        # 提交 Pipeline，设置第一个任务的初始参数
        work.pipeline_commit(pipeline, 5)
        
        print(f"Pipeline 已提交，ID: {pipeline.pipeline_id}")
        print(f"任务数量: {len(pipeline)}")


def example_manual_chaining():
    """
    手动链式调用示例（演示如何实现结果传递）
    """
    print("\n=== 手动链式调用示例 ===")
    
    queue = RedisQueue(name="manual_chain", host="localhost")
    
    with HiveWork(queue) as work:
        
        @work.delay_task()
        def step1(x):
            return x + 10
        
        @work.delay_task()
        def step2(x):
            return x * 2
        
        @work.delay_task()
        def step3(x):
            return f"结果: {x}"
        
        # 方式1: 手动链式调用（在工作进程中处理）
        print("方式1: 手动链式调用")
        
        # 方式2: 使用 Pipeline 组织任务，然后在外部处理
        print("方式2: 使用 Pipeline 组织任务")
        pipeline = Pipeline(step1(0), step2(0), step3(0))
        work.pipeline_commit(pipeline, 5)


def example_compare_with_group():
    """
    Pipeline 与 Group 的对比
    """
    print("\n=== Pipeline 与 Group 的对比 ===")
    
    queue = RedisQueue(name="compare", host="localhost")
    
    with HiveWork(queue) as work:
        
        @work.delay_task()
        def task_a(x):
            return f"A({x})"
        
        @work.delay_task()
        def task_b(x):
            return f"B({x})"
        
        from job_hive import Group
        
        # Group: 并行执行，互不影响
        group = Group(task_a("hello"), task_b("world"))
        work.group_commit(group)
        print("Group 已提交（并行执行）")
        
        # Pipeline: 串行执行，按顺序组织
        pipeline = Pipeline(task_a(""), task_b(""))
        work.pipeline_commit(pipeline, "hello")
        print("Pipeline 已提交（串行执行）")


if __name__ == '__main__':
    print("\n" + "="*60)
    print("Job Hive Pipeline 功能使用示例")
    print("="*60 + "\n")
    
    print("注意：")
    print("1. 需要 Python 3.10+")
    print("2. 需要 Redis 服务运行中")
    print("3. Pipeline 类提供任务顺序组织功能")
    print("4. 结果传递需要在工作进程中实现\n")
    
    # 取消注释以运行示例
    # example_basic_usage()
    # example_manual_chaining()
    # example_compare_with_group()
    
    print("="*60)
    print("示例代码查看完成！")
    print("="*60 + "\n")
