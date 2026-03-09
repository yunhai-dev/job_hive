from job_hive.job import Job
from job_hive.pipeline import Pipeline

# 定义测试函数
def add_one(x):
    return x + 1

def multiply_by_two(x):
    return x * 2

def subtract_three(x):
    return x - 3

# 测试 Pipeline 类
def test_pipeline():
    # 创建任务
    job1 = Job(add_one, 5)
    job2 = Job(multiply_by_two)
    job3 = Job(subtract_three)
    
    # 创建 pipeline
    pipeline = Pipeline(job1, job2, job3)
    
    # 执行 pipeline
    result = pipeline.execute()
    
    # 验证结果
    # 5 + 1 = 6
    # 6 * 2 = 12
    # 12 - 3 = 9
    assert result == 9, f"Expected 9, got {result}"
    print(f"Pipeline execution result: {result}")
    print("Test passed!")

if __name__ == "__main__":
    test_pipeline()