import sys
import os

# 添加项目根目录到 Python 路径
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from job_hive.queue import RedisQueue
from job_hive import HiveWork, Pipeline


def add_one(x):
    return x + 1


def multiply_by_two(x):
    return x * 2


def add_two_numbers(x, y):
    return x + y


def square_number(x):
    return x ** 2


def test_pipeline():
    """Test basic pipeline functionality"""
    work = HiveWork(queue=RedisQueue(
        name='test_pipeline',
        host='localhost',
        port=6379,
        db=1
    ))

    # Create delay tasks
    @work.delay_task()
    def add_one_task(x):
        return x + 1

    @work.delay_task()
    def multiply_by_two_task(x):
        return x * 2

    @work.delay_task()
    def square_task(x):
        return x ** 2

    # Create pipeline
    task1 = add_one_task(0)
    task2 = multiply_by_two_task(0)
    task3 = square_task(0)

    pipeline = Pipeline(task1, task2, task3)
    pipeline.set_initial_input(5)

    # Commit pipeline
    job = work.pipeline_commit(pipeline)
    print(f"Pipeline job committed with ID: {job.job_id}")

    # Wait for result (in a real scenario, you would run work.work() in a separate process)
    print("Test setup complete! Pipeline would execute: 5 → +1 → *2 → ^2 = 144")


if __name__ == '__main__':
    test_pipeline()
