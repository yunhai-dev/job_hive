from job_hive import HiveWork, Pipeline
from job_hive.queue import RedisQueue

# 1. 创建队列和 HiveWork 实例
queue = RedisQueue(name='my_queue', host='localhost', port=6379, password='password')
work = HiveWork(queue)


# 2. 使用 delay_task 装饰器定义任务
@work.delay_task()
def add(x, y):
    """第一个任务：x + y"""
    result = x + y
    print(f"[add] {x} + {y} = {result}")
    return result

@work.delay_task()
def multiply(x, y):
    """第二个任务：x * y
    x 会自动接收上一个任务的结果
    y 是额外传入的参数
    """
    result = x * y
    print(f"[multiply] {x} * {y} = {result}")
    return result

@work.delay_task()
def subtract(x, y):
    """第三个任务：x - y
    x 会自动接收上一个任务的结果
    y 是额外传入的参数
    """
    result = x - y
    print(f"[subtract] {x} - {y} = {result}")
    return result


# 3. 创建 Pipeline
# 执行流程: add(1, 2) -> 3
#           multiply(3, 10) -> 30  (3是上一个结果，10是传入的参数)
#           subtract(30, 5) -> 25  (30是上一个结果，5是传入的参数)
pipeline = Pipeline(
    add(1, 2),        # 第一个任务需要传入所有参数
    multiply(10),     # 只需要传入额外参数 y=10，x 会自动接收 3
    subtract(5)       # 只需要传入额外参数 y=5，x 会自动接收 30
)

# 4. 提交 pipeline 到队列
work.pipeline_commit(pipeline)
print(f"Pipeline submitted with {len(pipeline)} jobs")
print(f"First job ID: {pipeline.jobs[0].job_id}")
print(f"Pipeline ID: {pipeline.pipeline_id}")

# 5. 启动 worker 处理任务
if __name__ == '__main__':
    print("\nStarting worker...")
    work.work(prefetching=5, waiting=3)
