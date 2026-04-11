"""
Test for Pipeline functionality - simple usage like Group.
"""
from job_hive.queue import RedisQueue
from job_hive import HiveWork, Pipeline

work = HiveWork(queue=RedisQueue("test_pipeline"))


@work.delay_task()
def add_one(x):
    print(f"[Worker] add_one called with: {x}")
    return x + 1


@work.delay_task()
def multiply_by_two(x):
    print(f"[Worker] multiply_by_two called with: {x}")
    return x * 2


@work.delay_task()
def subtract_three(x):
    print(f"[Worker] subtract_three called with: {x}")
    return x - 3


if __name__ == '__main__':
    print("=== Job Hive Pipeline Test ===\n")

    pipeline = Pipeline(
        add_one(),
        multiply_by_two(),
        subtract_three(),
    )

    initial_value = 5
    print(f"Committing pipeline with initial value: {initial_value}")
    job_id = work.pipeline_commit(pipeline, initial_value)
    print(f"Pipeline job ID: {job_id}\n")

    print("Starting worker... (Press Ctrl+C to stop)")
    work.work(result_ttl=10)
