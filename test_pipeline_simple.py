from job_hive import HiveWork, Job, Pipeline
from job_hive.queue.redis_queue import RedisQueue

# Create a redis queue
queue = RedisQueue(name="test_pipeline_simple")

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

# Print pipeline information
print(f"Pipeline ID: {pipeline.pipeline_id}")
print(f"Number of jobs: {len(pipeline)}")
print(f"Jobs: {pipeline.jobs}")

# Commit the pipeline
result = work.pipeline_commit(pipeline)
print(f"Pipeline committed successfully: {result}")

# Check queue size
print(f"Queue size after commit: {len(work)}")
