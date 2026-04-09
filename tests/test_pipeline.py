# d:\work\rtdl\prj\job_hive\tests\test_pipeline.py
from job_hive import HiveWork, Pipeline
from job_hive.queue import RedisQueue


# 创建一些示例函数
def add_one(x):
    return x + 1


def multiply_by_two(x):
    return x * 2


def add_three(x):
    return x + 3


def greet(name):
    return f"Hello, {name}!"


def to_uppercase(text):
    return text.upper()


def add_exclamation(text):
    return text + "!"


def test_pipeline():
    """
    测试 pipeline 功能
    """
    print("开始测试 Pipeline 功能...")
    
    # 初始化队列和 worker
    queue = RedisQueue(name="test", host='192.168.11.157', password='yunhai')
    work = HiveWork(queue)
    
    # 使用装饰器定义任务
    @work.delay_task()
    def add_one_task(x):
        return x + 1
    
    @work.delay_task()
    def multiply_by_two_task(x):
        return x * 2
    
    @work.delay_task()
    def add_three_task(x):
        return x + 3
    
    @work.delay_task()
    def greet_task(name):
        return f"Hello, {name}!"
    
    @work.delay_task()
    def to_uppercase_task(text):
        return text.upper()
    
    @work.delay_task()
    def add_exclamation_task(text):
        return text + "!"
    
    # 测试 1：数字处理 pipeline
    print("\n=== 测试 1：数字处理 pipeline ===")
    task1 = add_one_task()
    task2 = multiply_by_two_task()
    task3 = add_three_task()
    
    pipeline1 = Pipeline(task1, task2, task3)
    job_id1 = work.pipeline_commit(pipeline1, 5)
    print(f"Pipeline 1 已提交，job_id: {job_id1}")
    print(f"预期计算：((5 + 1) * 2) + 3 = 15")
    
    # 测试 2：字符串处理 pipeline
    print("\n=== 测试 2：字符串处理 pipeline ===")
    task_a = greet_task()
    task_b = to_uppercase_task()
    task_c = add_exclamation_task()
    
    pipeline2 = Pipeline(task_a, task_b, task_c)
    job_id2 = work.pipeline_commit(pipeline2, "Alice")
    print(f"Pipeline 2 已提交，job_id: {job_id2}")
    print('预期结果："HELLO, ALICE!!"')
    
    # 测试 3：使用 add_task 方法添加任务
    print("\n=== 测试 3：使用 add_task 方法 ===")
    pipeline3 = Pipeline()
    pipeline3.add_task(add_one_task())
    pipeline3.add_task(multiply_by_two_task())
    job_id3 = work.pipeline_commit(pipeline3, 10)
    print(f"Pipeline 3 已提交，job_id: {job_id3}")
    print(f"预期计算：(10 + 1) * 2 = 22")
    
    print("\n测试准备完成！")
    print("请运行 worker 来执行这些 pipeline 任务。")


if __name__ == "__main__":
    test_pipeline()