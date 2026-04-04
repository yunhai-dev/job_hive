import sys
import os

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from job_hive import HiveWork, Pipeline
from job_hive.pipeline import _execute_pipeline


def test_pipeline_execution():
    """Test the core pipeline execution logic"""
    
    # 创建临时的 HiveWork 实例
    work = type('MockHiveWork', (), {})()
    
    # 定义任务
    @staticmethod
    def add_one(x):
        return x + 1
    
    @staticmethod
    def multiply_by_two(x):
        return x * 2
    
    @staticmethod
    def square(x):
        return x ** 2
    
    # 模拟 Job 规格
    job_specs = [
        ('__main__.add_one', (), {}),
        ('__main__.multiply_by_two', (), {}),
        ('__main__.square', (), {})
    ]
    
    # 注册函数到模块，以便 import_attribute 能找到
    import __main__
    __main__.add_one = add_one
    __main__.multiply_by_two = multiply_by_two
    __main__.square = square
    
    # 测试 Pipeline 执行
    result = _execute_pipeline(job_specs, (5,), {})
    print(f"Test 1 - Pipeline execution: 5 → +1 → *2 → ^2")
    print(f"Expected: ((5 + 1) * 2) ^ 2 = 144")
    print(f"Actual: {result}")
    assert result == 144, f"Expected 144, got {result}"
    print("✓ Test 1 passed!\n")
    
    # 测试 2：处理元组返回值
    @staticmethod
    def create_tuple(x):
        return (x, x + 1)
    
    @staticmethod
    def add_tuple(a, b):
        return a + b
    
    __main__.create_tuple = create_tuple
    __main__.add_tuple = add_tuple
    
    job_specs2 = [
        ('__main__.create_tuple', (), {}),
        ('__main__.add_tuple', (), {})
    ]
    
    result2 = _execute_pipeline(job_specs2, (5,), {})
    print(f"Test 2 - Tuple handling: 5 → (5,6) → 5+6")
    print(f"Expected: 11")
    print(f"Actual: {result2}")
    assert result2 == 11, f"Expected 11, got {result2}"
    print("✓ Test 2 passed!\n")
    
    # 测试 3：处理字典返回值
    @staticmethod
    def create_dict(x):
        return {'a': x, 'b': x * 2}
    
    @staticmethod
    def add_dict(a, b):
        return a + b
    
    __main__.create_dict = create_dict
    __main__.add_dict = add_dict
    
    job_specs3 = [
        ('__main__.create_dict', (), {}),
        ('__main__.add_dict', (), {})
    ]
    
    result3 = _execute_pipeline(job_specs3, (10,), {})
    print(f"Test 3 - Dict handling: 10 → {{'a':10, 'b':20}} → 10+20")
    print(f"Expected: 30")
    print(f"Actual: {result3}")
    assert result3 == 30, f"Expected 30, got {result3}"
    print("✓ Test 3 passed!\n")
    
    print("🎉 All tests passed!")


if __name__ == '__main__':
    test_pipeline_execution()
