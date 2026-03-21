from job_hive import HiveWork, Job, Pipeline
from job_hive.queue.redis_queue import RedisQueue

# 创建一个Redis队列
queue = RedisQueue(name="test_pipeline")

# 创建一个HiveWork实例
work = HiveWork(queue)

# 定义一些简单的任务函数
def add_one(x):
    return x + 1

def multiply_by_two(x):
    return x * 2

def subtract_three(x):
    return x - 3

# 创建任务
job1 = Job(add_one, 5)
job2 = Job(multiply_by_two, 0)  # 这里的参数会被忽略，使用前一个任务的结果
job3 = Job(subtract_three, 0)   # 这里的参数会被忽略，使用前一个任务的结果

# 创建pipeline
pipeline = Pipeline(job1, job2, job3)

# 执行pipeline
result = work.pipeline_commit(pipeline)

# 打印结果
print(f"Pipeline result: {result.result}")
print(f"Expected result: ((5 + 1) * 2) - 3 = 9")

# 清理队列
queue.clear()
queue.close()
