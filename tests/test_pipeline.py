from job_hive.queue import RedisQueue
from job_hive import HiveWork, Job, Pipeline

work = HiveWork(queue=RedisQueue(name="pipeline_test", host='192.168.11.157', password='yunhai'))


@work.delay_task()
def add_one(x):
    """给输入值加1"""
    result = x + 1
    print(f"add_one({x}) = {result}")
    return result


@work.delay_task()
def multiply_by_two(x):
    """将输入值乘以2"""
    result = x * 2
    print(f"multiply_by_two({x}) = {result}")
    return result


@work.delay_task()
def to_string(x):
    """将输入转换为字符串并添加前缀"""
    result = f"Result: {x}"
    print(f"to_string({x}) = {result}")
    return result


if __name__ == '__main__':
    # 测试pipeline本地执行
    print("=== 测试Pipeline本地执行 ===")
    pipeline = Pipeline(
        add_one(5),      # 5 + 1 = 6
        multiply_by_two(),  # 6 * 2 = 12
        to_string()      # "Result: 12"
    )

    # 本地执行pipeline
    result = pipeline.execute()
    print(f"Pipeline本地执行结果: {result}")
    assert result == "Result: 12", f"Expected 'Result: 12', got {result}"
    print("本地执行测试通过!")

    # 提交pipeline到队列
    print("\n=== 提交Pipeline到队列 ===")
    pipeline2 = Pipeline(
        add_one(0),      # 第一个任务的初始参数会被initial_input覆盖
        multiply_by_two(),
        to_string()
    )

    # 提交pipeline，指定初始输入为10
    # 预期: 10 + 1 = 11, 11 * 2 = 22, "Result: 22"
    job_id = work.pipeline_commit(pipeline2, initial_input=10)
    print(f"Pipeline已提交，job_id: {job_id}")

    # 启动worker处理任务
    print("\n=== 启动Worker处理任务 ===")
    work.work(result_ttl=30)
