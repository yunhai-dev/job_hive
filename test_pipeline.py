from job_hive import HiveWork, Job, Pipeline
from job_hive.queue.redis_queue import RedisQueue
import time

# Create a redis queue
queue = RedisQueue(name="test_pipeline")

# Create a HiveWork instance
work = HiveWork(queue)

# Define some test functions
def add_one(x):
    return x + 1

def multiply_by_two(x):
    return x * 2

def subtract_three(x):
    return x - 3

# Create jobs for the pipeline
job1 = Job(add_one, 10)
job2 = Job(multiply_by_two)
job3 = Job(subtract_three)

# Create a pipeline
pipeline = Pipeline(job1, job2, job3)

# Commit the pipeline
work.pipeline_commit(pipeline)

# Start working
print("Starting to work...")
work.work(prefetching=1, waiting=1, concurrent=1, result_ttl=60)
