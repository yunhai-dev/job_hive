from job_hive.queue import RedisQueue
from job_hive import HiveWork
from job_hive import Pipeline

work = HiveWork(queue=RedisQueue(name="test_pipeline"))


@work.delay_task()
def add_one(x):
    print('add_one:', x)
    return x + 1


@work.delay_task()
def multiply_by_two(x):
    print('multiply_by_two:', x)
    return x * 2


@work.delay_task()
def subtract_three(x):
    print('subtract_three:', x)
    return x - 3


@work.delay_task()
def create_tuple(x):
    print('create_tuple:', x)
    return (x, x * 2)


@work.delay_task()
def combine_values(a, b):
    print('combine_values:', a, b)
    return a + b


if __name__ == '__main__':
    print("Test 1: Simple pipeline with 3 tasks")
    pipeline1 = Pipeline(
        add_one(),
        multiply_by_two(),
        subtract_three()
    )
    job_id1 = work.pipeline_commit(pipeline1, 5)
    print(f"Pipeline 1 job ID: {job_id1}")
    print(f"Expected result: ((5 + 1) * 2) - 3 = 9")
    print()

    print("Test 2: Pipeline with tuple passing")
    pipeline2 = Pipeline(
        create_tuple(),
        combine_values()
    )
    job_id2 = work.pipeline_commit(pipeline2, 10)
    print(f"Pipeline 2 job ID: {job_id2}")
    print(f"Expected result: 10 + 20 = 30")
    
    work.work(result_ttl=30)
