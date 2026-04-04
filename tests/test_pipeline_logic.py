import sys
import os

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from job_hive.pipeline import _execute_pipeline, PipelineExecutionError


def test_pipeline_execution():
    """Test the core pipeline execution logic"""
    
    # 定义测试函数
    def add_one(x):
        return x + 1
    
    def multiply_by_two(x):
        return x * 2
    
    def square(x):
        return x ** 2
    
    # 注册函数到模块，以便 import_attribute 能找到
    import __main__
    __main__.add_one = add_one
    __main__.multiply_by_two = multiply_by_two
    __main__.square = square
    
    # 测试 1：基本 Pipeline 执行
    job_specs = [
        ('__main__.add_one', (), {}),
        ('__main__.multiply_by_two', (), {}),
        ('__main__.square', (), {})
    ]
    
    result = _execute_pipeline(job_specs, (5,), {})
    print(f"Test 1 - Basic pipeline: 5 → +1 → *2 → ^2")
    print(f"Expected: ((5 + 1) * 2) ^ 2 = 144")
    print(f"Actual: {result}")
    assert result == 144, f"Expected 144, got {result}"
    print("✓ Test 1 passed!\n")
    
    # 测试 2：元组返回值处理
    def create_tuple(x):
        return (x, x + 1)
    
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
    
    # 测试 3：字典返回值处理
    def create_dict(x):
        return {'a': x, 'b': x * 2}
    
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
    
    # 测试 4：普通对象传递
    class MyObject:
        def __init__(self, value):
            self.value = value
    
    def create_object(x):
        return MyObject(x)
    
    def get_object_value(obj):
        return obj.value * 2
    
    __main__.MyObject = MyObject
    __main__.create_object = create_object
    __main__.get_object_value = get_object_value
    
    job_specs4 = [
        ('__main__.create_object', (), {}),
        ('__main__.get_object_value', (), {})
    ]
    
    result4 = _execute_pipeline(job_specs4, (21,), {})
    print(f"Test 4 - Object handling: 21 → MyObject(21) → 21*2")
    print(f"Expected: 42")
    print(f"Actual: {result4}")
    assert result4 == 42, f"Expected 42, got {result4}"
    print("✓ Test 4 passed!\n")
    
    # 测试 5：异常处理
    def fail_miserably(x):
        raise ValueError("Something went wrong!")
    
    __main__.fail_miserably = fail_miserably
    
    job_specs5 = [
        ('__main__.add_one', (), {}),
        ('__main__.fail_miserably', (), {}),
        ('__main__.square', (), {})
    ]
    
    print(f"Test 5 - Exception handling")
    try:
        _execute_pipeline(job_specs5, (10,), {})
        assert False, "Expected PipelineExecutionError was not raised"
    except PipelineExecutionError as e:
        print(f"  ✓ Caught expected error: {e}")
        print(f"  ✓ Failed at task index: {e.failed_task_index}")
        assert e.failed_task_index == 1, f"Expected failure at index 1, got {e.failed_task_index}"
        assert isinstance(e.original_exception, ValueError), "Original exception should be ValueError"
    print("✓ Test 5 passed!\n")
    
    print("🎉 All tests passed!")


if __name__ == '__main__':
    test_pipeline_execution()
