from job_hive import HiveWork
from job_hive.queue import RedisQueue

if __name__ == '__main__':
    # 使用本地Redis服务器（默认地址和端口）
    with HiveWork(queue=RedisQueue(
            name="test_local",
            host="localhost",
            port=6379,
            password=None
    )) as work:
        # 推送一个简单的任务
        job_id = work.push(print, "Hello, Job Hive!")
        print(f"Job ID: {job_id}")
        # 启动工作模式接收任务
        print("Starting work mode...")
        # 启动工作模式，设置结果保留时间为30秒
        work.work(result_ttl=30)