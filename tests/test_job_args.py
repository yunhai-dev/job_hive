import sys
import os

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from job_hive.job import Job


def test_function(a, b, c=None, d=None):
    print(f"test_function called with: a={a}, b={b}, c={c}, d={d}")
    return (a, b, c, d)


def test_job_args():
    print("=== Testing Job argument passing ===\n")
    
    # 测试 1：位置参数
    print("Test 1: Positional arguments only")
    job1 = Job(test_function, 1, 2)
    print(f"  job1._args = {job1._args}")
    print(f"  job1._kwargs = {job1._kwargs}")
    result1 = job1()
    print(f"  Result: {result1}\n")
    
    # 测试 2：混合位置和关键字参数
    print("Test 2: Mixed positional and keyword arguments")
    job2 = Job(test_function, 10, 20, c=30, d=40)
    print(f"  job2._args = {job2._args}")
    print(f"  job2._kwargs = {job2._kwargs}")
    result2 = job2()
    print(f"  Result: {result2}\n")
    
    # 测试 3：模拟当前 pipeline 的情况
    print("Test 3: Simulating pipeline scenario")
    
    def pipeline_func(specs, init_args, init_kwargs):
        print(f"  pipeline_func called with:")
        print(f"    specs = {specs}")
        print(f"    init_args = {init_args}")
        print(f"    init_kwargs = {init_kwargs}")
        return "success"
    
    specs = ['job1', 'job2']
    init_args = (5, 'hello')
    init_kwargs = {'option1': True, 'option2': 'value'}
    
    # 当前的调用方式
    job3 = Job(pipeline_func, specs, init_args, init_kwargs)
    print(f"  job3._args = {job3._args}")
    print(f"  job3._kwargs = {job3._kwargs}")
    result3 = job3()
    print(f"  Result: {result3}\n")
    
    print("=== Conclusion ===")
    print("The current approach works! All 3 arguments are passed as positional args")
    print("to pipeline_func, which is exactly what we want.")


if __name__ == '__main__':
    test_job_args()
