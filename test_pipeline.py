from job_hive import HiveWork
from job_hive.queue import RedisQueue
import traceback

# 定义 pipeline 中的任务
def task1(x):
    print(f"Task 1: {x}")
    return x + 1

def task2(x):
    print(f"Task 2: {x}")
    return x * 2

def task3(x):
    print(f"Task 3: {x}")
    return x - 3

if __name__ == '__main__':
    try:
        # 使用本地Redis服务器（默认地址和端口）
        with HiveWork(queue=RedisQueue(
                name="test_pipeline",
                host="localhost",
                port=6379,
                password=None
        )) as work:
            # 创建 pipeline
            pipeline = work.pipeline(task1, task2, task3)
            
            # 提交 pipeline 任务，传入初始参数
            job_id = work.pipeline_commit(pipeline, 5)
            print(f"Pipeline Job ID: {job_id}")
            
            # 启动工作模式接收任务
            print("Starting work mode...")
            # 启动工作模式，设置结果保留时间为30秒
            work.work(result_ttl=30)
    except Exception as e:
        print(f"Error: {e}")
        traceback.print_exc()