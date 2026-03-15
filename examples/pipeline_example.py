# -*- coding: utf-8 -*-
"""
Pipeline 功能使用示例

Pipeline 是 job_hive 的任务流水线功能，可以将多个任务按顺序串联执行，
上一个任务的返回结果作为下一个任务的入参。

使用要求：
- Python 3.10+
- Redis 服务
"""

from job_hive import HiveWork, Pipeline
from job_hive.queue import RedisQueue


def example_basic_pipeline():
    """
    基本 Pipeline 使用示例
    
    场景：数据处理流水线
    1. 从数据库读取数据
    2. 清洗数据
    3. 分析数据
    4. 保存结果
    """
    print("=== 基本 Pipeline 使用示例 ===")
    
    # 连接到 Redis
    queue = RedisQueue(
        name="data_pipeline",
        host="localhost",
        port=6379,
        password=None  # 如果有密码请填写
    )
    
    with HiveWork(queue) as work:
        
        # 定义任务函数
        @work.delay_task()
        def read_data(source):
            """从数据源读取数据"""
            print(f"从 {source} 读取数据")
            return {"data": [1, 2, 3, 4, 5], "source": source}
        
        @work.delay_task()
        def clean_data(raw_data):
            """清洗数据"""
            print(f"清洗数据: {raw_data}")
            data = raw_data["data"]
            # 过滤掉小于 2 的数据
            cleaned = [x for x in data if x >= 2]
            return {"data": cleaned, "source": raw_data["source"]}
        
        @work.delay_task()
        def analyze_data(cleaned_data):
            """分析数据"""
            print(f"分析数据: {cleaned_data}")
            data = cleaned_data["data"]
            result = {
                "sum": sum(data),
                "avg": sum(data) / len(data),
                "count": len(data),
                "source": cleaned_data["source"]
            }
            return result
        
        @work.delay_task()
        def save_result(analysis_result):
            """保存分析结果"""
            print(f"保存结果: {analysis_result}")
            return f"结果已保存: 总和={analysis_result['sum']}, 平均值={analysis_result['avg']}"
        
        # 创建 Pipeline
        # 注意：这里的参数会被 pipeline_commit 传入的参数覆盖
        pipeline = Pipeline(
            read_data(""),      # 第一个任务的入参
            clean_data({}),     # 第二个任务的入参（会被覆盖）
            analyze_data({}),   # 第三个任务的入参（会被覆盖）
            save_result({})     # 第四个任务的入参（会被覆盖）
        )
        
        # 提交 Pipeline，设置第一个任务的初始参数
        # 第一个任务接收 "database" 作为参数
        work.pipeline_commit(pipeline, "database")
        
        print(f"Pipeline 已提交，ID: {pipeline.pipeline_id}")
        print(f"任务数量: {len(pipeline)}")
        
        # 启动工作进程处理任务
        # work.work()


def example_pipeline_with_context():
    """
    使用上下文管理器的 Pipeline 示例
    """
    print("\n=== 使用上下文管理器的 Pipeline 示例 ===")
    
    queue = RedisQueue(name="pipeline_context", host="localhost")
    
    with HiveWork(queue) as work:
        
        @work.delay_task()
        def step1(x):
            return x + 10
        
        @work.delay_task()
        def step2(x):
            return x * 2
        
        @work.delay_task()
        def step3(x):
            return f"最终结果: {x}"
        
        # 使用上下文管理器创建 Pipeline
        with Pipeline(step1(0), step2(0), step3(0)) as pipeline:
            # 在 with 块内，pipeline 还未被锁定
            print(f"Pipeline 任务数: {len(pipeline)}")
        
        # 提交 Pipeline
        work.pipeline_commit(pipeline, 5)
        
        print(f"Pipeline 提交后锁定状态: {pipeline.lock}")


def example_dynamic_pipeline():
    """
    动态添加任务的 Pipeline 示例
    """
    print("\n=== 动态添加任务的 Pipeline 示例 ===")
    
    queue = RedisQueue(name="dynamic_pipeline", host="localhost")
    
    with HiveWork(queue) as work:
        
        @work.delay_task()
        def task_a(x):
            return f"A({x})"
        
        @work.delay_task()
        def task_b(x):
            return f"B({x})"
        
        @work.delay_task()
        def task_c(x):
            return f"C({x})"
        
        # 创建空的 Pipeline
        pipeline = Pipeline()
        
        # 动态添加任务
        pipeline.add_task(task_a(""))
        pipeline.add_task(task_b(""))
        pipeline.add_task(task_c(""))
        
        print(f"动态添加后的任务数: {len(pipeline)}")
        
        # 提交 Pipeline
        work.pipeline_commit(pipeline, "start")


def example_pipeline_vs_group():
    """
    Pipeline 与 Group 的对比示例
    """
    print("\n=== Pipeline 与 Group 的对比示例 ===")
    
    queue = RedisQueue(name="compare", host="localhost")
    
    with HiveWork(queue) as work:
        
        @work.delay_task()
        def process_data(data):
            return data.upper()
        
        @work.delay_task()
        def add_prefix(text):
            return f"PREFIX: {text}"
        
        @work.delay_task()
        def add_suffix(text):
            return f"{text} :SUFFIX"
        
        # Group：并行执行，互不影响
        from job_hive import Group
        
        group = Group(
            process_data("hello"),
            add_prefix("world"),
            add_suffix("test")
        )
        work.group_commit(group)
        print("Group 已提交（并行执行）")
        
        # Pipeline：串行执行，结果传递
        pipeline = Pipeline(
            process_data(""),
            add_prefix(""),
            add_suffix("")
        )
        work.pipeline_commit(pipeline, "hello")
        print("Pipeline 已提交（串行执行，结果传递）")
        
        print("\n区别：")
        print("- Group: 所有任务同时执行，互不影响")
        print("- Pipeline: 任务按顺序执行，上一个任务的输出作为下一个任务的输入")


def example_error_handling():
    """
    Pipeline 错误处理示例
    """
    print("\n=== Pipeline 错误处理示例 ===")
    
    queue = RedisQueue(name="error_handling", host="localhost")
    
    with HiveWork(queue) as work:
        
        @work.delay_task()
        def may_fail(x):
            if x < 0:
                raise ValueError("输入不能为负数")
            return x * 2
        
        @work.delay_task()
        def handle_result(x):
            return f"处理结果: {x}"
        
        # 创建 Pipeline
        pipeline = Pipeline(
            may_fail(0),
            handle_result(0)
        )
        
        try:
            # 使用负数会触发错误
            work.pipeline_commit(pipeline, -5)
        except Exception as e:
            print(f"Pipeline 执行出错: {e}")


if __name__ == '__main__':
    print("\n" + "="*60)
    print("Job Hive Pipeline 功能使用示例")
    print("="*60 + "\n")
    
    print("注意：运行这些示例需要：")
    print("1. Python 3.10+")
    print("2. Redis 服务运行中")
    print("3. 安装 job_hive: pip install job_hive\n")
    
    # 取消注释以运行示例
    # example_basic_pipeline()
    # example_pipeline_with_context()
    # example_dynamic_pipeline()
    # example_pipeline_vs_group()
    # example_error_handling()
    
    print("="*60)
    print("示例代码查看完成！")
    print("="*60 + "\n")
