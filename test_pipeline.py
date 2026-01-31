"""
测试Pipeline功能的示例代码
"""
import time
from job_hive import Job, Pipeline, HiveWork
from job_hive.queue.redis_queue import RedisQueue


# 定义一些测试函数
def add_numbers(a, b):
    """将两个数字相加"""
    print(f"执行加法: {a} + {b} = {a + b}")
    time.sleep(1)  # 模拟耗时操作
    return a + b


def multiply_by_two(x):
    """将数字乘以2"""
    print(f"执行乘法: {x} * 2 = {x * 2}")
    time.sleep(1)  # 模拟耗时操作
    return x * 2


def subtract_five(y):
    """从数字中减去5"""
    print(f"执行减法: {y} - 5 = {y - 5}")
    time.sleep(1)  # 模拟耗时操作
    return y - 5


def format_result(z):
    """格式化结果"""
    print(f"格式化结果: {z}")
    time.sleep(1)  # 模拟耗时操作
    return f"最终结果是: {z}"


def test_pipeline_sync():
    """测试Pipeline同步执行功能"""
    print("=== 测试Pipeline同步执行功能 ===")
    
    # 创建Job对象
    job1 = Job(add_numbers, 5, 3)
    job2 = Job(multiply_by_two)
    job3 = Job(subtract_five)
    job4 = Job(format_result)
    
    # 创建Pipeline
    pipeline = Pipeline(job1, job2, job3, job4)
    
    # 同步执行Pipeline
    print("开始同步执行Pipeline...")
    result = pipeline.execute()
    print(f"Pipeline执行结果: {result}")
    print(f"Pipeline状态: {pipeline.status}")
    print()


def test_pipeline_with_queue():
    """测试通过队列异步执行Pipeline"""
    print("=== 测试通过队列异步执行Pipeline ===")
    
    # 创建Redis队列和工作器
    queue = RedisQueue()
    worker = HiveWork(queue)
    
    # 创建Job对象
    job1 = Job(add_numbers, 10, 20)
    job2 = Job(multiply_by_two)
    job3 = Job(subtract_five)
    job4 = Job(format_result)
    
    # 创建Pipeline
    pipeline = Pipeline(job1, job2, job3, job4)
    
    # 提交Pipeline到队列
    print("提交Pipeline到队列...")
    job_id = worker.pipeline_commit(pipeline)
    print(f"Pipeline已提交到队列，任务ID: {job_id}")
    
    # 等待任务完成
    print("等待任务完成...")
    completed_job = worker.wait(job_id)
    
    if completed_job and completed_job.status.value == "success":
        print(f"Pipeline执行成功，结果: {completed_job.result}")
    else:
        print(f"Pipeline执行失败，错误: {completed_job.error if completed_job else 'Unknown error'}")
    
    print()


def test_pipeline_with_different_args():
    """测试Pipeline使用不同参数的情况"""
    print("=== 测试Pipeline使用不同参数的情况 ===")
    
    # 创建Job对象（不包含初始参数）
    job1 = Job(add_numbers)  # 参数将在execute时提供
    job2 = Job(multiply_by_two)
    job3 = Job(subtract_five)
    
    # 创建Pipeline
    pipeline = Pipeline(job1, job2, job3)
    
    # 同步执行Pipeline，提供初始参数
    print("开始同步执行Pipeline，提供初始参数...")
    result = pipeline.execute((15, 25))  # 15 + 25 = 40, 40 * 2 = 80, 80 - 5 = 75
    print(f"Pipeline执行结果: {result}")
    print()


def test_pipeline_mixed_execution():
    """测试Pipeline混合执行模式"""
    print("=== 测试Pipeline混合执行模式 ===")
    
    # 创建Redis队列和工作器
    queue = RedisQueue()
    worker = HiveWork(queue)
    
    # 创建Job对象
    job1 = Job(add_numbers, 7, 8)
    job2 = Job(multiply_by_two)
    job3 = Job(subtract_five)
    
    # 创建Pipeline
    pipeline = Pipeline(job1, job2, job3)
    
    # 1. 先同步执行
    print("1. 同步执行Pipeline...")
    sync_result = pipeline.execute()
    print(f"同步执行结果: {sync_result}")
    
    # 2. 再异步执行（需要创建新的Pipeline，因为已经执行过的Pipeline不能重复执行）
    job1_async = Job(add_numbers, 7, 8)
    job2_async = Job(multiply_by_two)
    job3_async = Job(subtract_five)
    pipeline_async = Pipeline(job1_async, job2_async, job3_async)
    
    print("2. 异步执行Pipeline...")
    job_id = worker.pipeline_commit(pipeline_async)
    print(f"Pipeline已提交到队列，任务ID: {job_id}")
    
    # 等待任务完成
    completed_job = worker.wait(job_id)
    
    if completed_job and completed_job.status.value == "success":
        print(f"异步执行结果: {completed_job.result}")
    else:
        print(f"异步执行失败，错误: {completed_job.error if completed_job else 'Unknown error'}")
    
    print()


if __name__ == "__main__":
    # 运行所有测试
    test_pipeline_sync()
    test_pipeline_with_queue()
    test_pipeline_with_different_args()
    test_pipeline_mixed_execution()