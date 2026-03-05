from job_hive.queue import RedisQueue
from job_hive import HiveWork, Pipeline


# 创建示例任务函数
def add_one(x):
    """简单的加1函数"""
    print(f"add_one 执行: {x} + 1 = {x + 1}")
    return x + 1


def multiply_by_two(x):
    """简单的乘以2函数"""
    print(f"multiply_by_two 执行: {x} * 2 = {x * 2}")
    return x * 2


def add_three(x):
    """简单的加3函数"""
    print(f"add_three 执行: {x} + 3 = {x + 3}")
    return x + 3


if __name__ == '__main__':
    # 创建工作队列和工作实例
    # 注意：这里需要根据您的实际情况修改 Redis 连接参数
    work = HiveWork(queue=RedisQueue(name="test_pipeline", host='localhost', port=6379, db=0))
    
    # 创建延迟任务装饰器
    @work.delay_task()
    def task_add_one(x):
        return add_one(x)
    
    @work.delay_task()
    def task_multiply_by_two(x):
        return multiply_by_two(x)
    
    @work.delay_task()
    def task_add_three(x):
        return add_three(x)
    
    # 创建 Pipeline
    pipeline = Pipeline(
        task_add_one(10),     # 第一个任务：10 + 1 = 11
        task_multiply_by_two(),  # 第二个任务：11 * 2 = 22
        task_add_three()      # 第三个任务：22 + 3 = 25
    )
    
    # 提交 Pipeline，初始参数为 10
    print("提交 Pipeline...")
    pipeline_job_id = work.pipeline_commit(pipeline, 10)
    print(f"Pipeline 任务 ID: {pipeline_job_id}")
    
    # 启动工作进程（可选，根据需要是否开启）
    # work.work(result_ttl=30)
