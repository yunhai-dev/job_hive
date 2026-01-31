"""
测试Pipeline通过队列执行的功能
"""
from job_hive import Job, Pipeline, HiveWork
from job_hive.queue.redis_queue import RedisQueue


# 定义简单的任务函数
def add(a, b):
    """加法函数"""
    result = a + b
    print(f"执行加法: {a} + {b} = {result}")
    return result


def multiply(x):
    """乘法函数"""
    result = x * 2
    print(f"执行乘法: {x} * 2 = {result}")
    return result


def main():
    """主函数，演示Pipeline通过队列执行"""
    print("=== 测试Pipeline通过队列执行 ===")
    
    # 创建Redis队列和工作器
    queue = RedisQueue("test_pipeline_queue")
    worker = HiveWork(queue)
    
    # 创建Job对象
    job1 = Job(add, 5, 3)  # 5 + 3 = 8
    job2 = Job(multiply)   # 8 * 2 = 16
    
    # 创建Pipeline
    pipeline = Pipeline(job1, job2)
    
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
    
    print("\nPipeline队列执行功能验证完成！")


if __name__ == "__main__":
    main()