from job_hive.queue import RedisQueue
from job_hive import HiveWork
from job_hive import Pipeline

work = HiveWork(queue=RedisQueue(name="test", host='192.168.11.157', password='yunhai'))


@work.delay_task()
def add_one(number):
    print(f"Adding one to {number}")
    return number + 1


@work.delay_task()
def multiply_by_two(number):
    print(f"Multiplying {number} by two")
    return number * 2


@work.delay_task()
def subtract_three(number):
    print(f"Subtracting three from {number}")
    return number - 3


@work.delay_task()
def square(number):
    print(f"Squaring {number}")
    return number * number


if __name__ == '__main__':
    # Create a pipeline that executes jobs sequentially
    # The pipeline will: 5 + 1 = 6, then 6 * 2 = 12, then 12 - 3 = 9, then 9^2 = 81
    pipeline = Pipeline(
        add_one(5),
        multiply_by_two(0),  # The 0 will be replaced with the previous result
        subtract_three(0),   # The 0 will be replaced with the previous result
        square(0)            # The 0 will be replaced with the previous result
    )
    
    # Commit the pipeline
    work.pipeline_commit(pipeline)
    
    # Start working
    work.work(result_ttl=30)
