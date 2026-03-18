from job_hive.queue import RedisQueue
from job_hive import HiveWork, Job
from job_hive import Pipeline

work = HiveWork(queue=RedisQueue(name="test_pipeline", host='192.168.11.157', password='yunhai'))


@work.delay_task()
def add_one(x):
    """Add one to the input"""
    print(f'add_one: input={x}')
    result = x + 1
    print(f'add_one: output={result}')
    return result


@work.delay_task()
def multiply_by_two(x):
    """Multiply input by two"""
    print(f'multiply_by_two: input={x}')
    result = x * 2
    print(f'multiply_by_two: output={result}')
    return result


@work.delay_task()
def to_string(x):
    """Convert input to string"""
    print(f'to_string: input={x}')
    result = f"Result: {x}"
    print(f'to_string: output={result}')
    return result


@work.delay_task()
def combine(a, b):
    """Combine two values"""
    print(f'combine: input a={a}, b={b}')
    result = f"{a} - {b}"
    print(f'combine: output={result}')
    return result


if __name__ == '__main__':
    # Test 1: Simple pipeline with single argument
    print("=" * 50)
    print("Test 1: Simple pipeline (add_one -> multiply_by_two -> to_string)")
    print("Expected: ((5 + 1) * 2) = 12 -> 'Result: 12'")
    print("=" * 50)

    pipeline = Pipeline(
        add_one(0),  # Placeholder, actual input will be provided at commit
        multiply_by_two(0),
        to_string(0),
    )
    work.pipeline_commit(pipeline, 5)
    print(f"Pipeline committed with job_id: {pipeline._pipeline_job_id}")

    # Test 2: Pipeline with tuple result handling
    print("\n" + "=" * 50)
    print("Test 2: Pipeline with tuple unpacking")
    print("Expected: combine(10, 20) -> '10 - 20'")
    print("=" * 50)

    pipeline2 = Pipeline(
        combine(0, 0),  # Will be called with (10, 20)
    )
    work.pipeline_commit(pipeline2, 10, 20)
    print(f"Pipeline committed with job_id: {pipeline2._pipeline_job_id}")

    # Start worker to process jobs
    print("\n" + "=" * 50)
    print("Starting worker...")
    print("=" * 50)
    work.work(result_ttl=30)
