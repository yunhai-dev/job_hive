"""
简单的Pipeline示例，用于验证功能
"""
from job_hive import Job, Pipeline


# 定义简单的任务函数
def add(a, b):
    """加法函数"""
    return a + b


def multiply(x):
    """乘法函数"""
    return x * 2


def main():
    """主函数，演示Pipeline的使用"""
    print("=== Pipeline功能验证 ===")
    
    # 创建Job对象
    job1 = Job(add, 5, 3)  # 5 + 3 = 8
    job2 = Job(multiply)    # 8 * 2 = 16
    
    # 创建Pipeline
    pipeline = Pipeline(job1, job2)
    
    # 同步执行Pipeline
    print("同步执行Pipeline:")
    result = pipeline.execute()
    print(f"结果: {result}")  # 应该输出 16
    
    # 创建另一个Pipeline，使用不同的初始参数
    job3 = Job(add)  # 不提供参数，在execute时提供
    job4 = Job(multiply)
    pipeline2 = Pipeline(job3, job4)
    
    print("\n使用不同参数执行Pipeline:")
    result2 = pipeline2.execute((10, 20))  # 10 + 20 = 30, 30 * 2 = 60
    print(f"结果: {result2}")  # 应该输出 60
    
    print("\nPipeline功能验证完成！")


if __name__ == "__main__":
    main()