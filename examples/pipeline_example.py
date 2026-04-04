"""
Pipeline 功能使用示例
"""
import sys
import os

# 添加项目根目录到 Python 路径
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from job_hive.queue import RedisQueue
from job_hive import HiveWork, Pipeline


def main():
    # 初始化 HiveWork
    work = HiveWork(queue=RedisQueue(
        name='pipeline_demo',
        host='localhost',
        port=6379,
        db=0
    ))

    # 1. 定义任务函数
    @work.delay_task()
    def fetch_data(source: str) -> dict:
        """模拟从数据源获取数据"""
        print(f"Fetching data from {source}")
        return {
            'source': source,
            'data': [1, 2, 3, 4, 5],
            'timestamp': '2024-01-01'
        }

    @work.delay_task()
    def process_data(data: dict) -> dict:
        """处理数据 - 计算总和"""
        print(f"Processing data: {data}")
        data['sum'] = sum(data['data'])
        data['processed'] = True
        return data

    @work.delay_task()
    def save_result(result: dict) -> str:
        """保存结果"""
        print(f"Saving result: {result}")
        return f"Result saved successfully! Sum: {result['sum']}"

    # 2. 创建 Pipeline
    # 注意：创建任务时使用任意占位参数，Pipeline 会自动覆盖为前一个任务的结果
    task1 = fetch_data(None)
    task2 = process_data(None)
    task3 = save_result(None)

    pipeline = Pipeline(task1, task2, task3)

    # 3. 设置第一个任务的输入参数（这是唯一真实需要的输入）
    pipeline.set_initial_input('database')

    # 4. 提交 Pipeline
    job = work.pipeline_commit(pipeline)
    print(f"Pipeline submitted with job ID: {job.job_id}")
    print("\nPipeline will execute:")
    print("  1. fetch_data('database')")
    print("  2. process_data(result_from_fetch)")
    print("  3. save_result(result_from_process)")

    # 5. 启动 worker 处理任务（在实际应用中通常在另一个进程中运行）
    print("\nStarting worker to process pipeline...")
    work.work(waiting=1, concurrent=1)


if __name__ == '__main__':
    main()
