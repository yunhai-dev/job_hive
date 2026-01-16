from job_hive.queue import RedisQueue
from job_hive import HiveWork, Pipeline
import time

work = HiveWork(queue=RedisQueue(name="test", host='192.168.11.157', password='yunhai'))


@work.delay_task()
def add_one(x):
    """加1操作"""
    print(f"执行add_one({x})")
    time.sleep(1)  # 模拟耗时操作
    return x + 1


@work.delay_task()
def multiply_by_two(x):
    """乘以2操作"""
    print(f"执行multiply_by_two({x})")
    time.sleep(1)  # 模拟耗时操作
    return x * 2


@work.delay_task()
def subtract_three(x):
    """减3操作"""
    print(f"执行subtract_three({x})")
    time.sleep(1)  # 模拟耗时操作
    return x - 3


@work.delay_task()
def format_result(x):
    """格式化结果"""
    print(f"执行format_result({x})")
    return f"最终结果: {x}"


if __name__ == '__main__':
    print("=== 测试Pipeline功能 ===")
    print("Pipeline流程: (初始值 + 1) * 2 - 3 然后格式化")
    print("初始值: 5")
    print("预期结果: ((5 + 1) * 2) - 3 = 9")
    print()
    
    # 创建pipeline
    pipeline = Pipeline(
        add_one,
        multiply_by_two,
        subtract_three,
        format_result
    )
    
    # 提交pipeline，初始值为5
    pipeline_id = work.pipeline_commit(pipeline, 5)
    print(f"Pipeline已提交，ID: {pipeline_id}")
    print()
    
    # 开始执行任务
    print("开始执行任务...")
    work.work(result_ttl=30)
