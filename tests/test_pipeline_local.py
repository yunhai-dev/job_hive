"""
本地测试 Pipeline 功能，不依赖 Redis 服务
"""
import sys
sys.path.insert(0, '/home/james/project/job_hive')

from job_hive.job import Job
from job_hive.pipeline import Pipeline


def add_one(x):
    """给输入值加1"""
    result = x + 1
    print(f"add_one({x}) = {result}")
    return result


def multiply_by_two(x):
    """将输入值乘以2"""
    result = x * 2
    print(f"multiply_by_two({x}) = {result}")
    return result


def to_string(x):
    """将输入值转换为字符串"""
    result = f"Result: {x}"
    print(f"to_string({x}) = {result}")
    return result


def combine(a, b):
    """合并两个参数"""
    result = a + b
    print(f"combine({a}, {b}) = {result}")
    return result


def return_tuple(x):
    """返回元组，用于测试多个参数传递"""
    result = (x, x * 2)
    print(f"return_tuple({x}) = {result}")
    return result


def test_pipeline_basic():
    """测试基本 Pipeline 功能"""
    print("=" * 50)
    print("测试1: 基本 Pipeline 功能")
    print("=" * 50)

    # 创建 Job 对象（使用 delay_task 风格）
    job1 = Job(add_one)
    job2 = Job(multiply_by_two)
    job3 = Job(to_string)

    pipeline = Pipeline(job1, job2, job3)
    pipeline.set_initial_params(5)

    result = pipeline.execute()
    print(f"最终结果: {result}")
    assert result == "Result: 12", f"期望 'Result: 12', 实际 '{result}'"
    print("✓ 测试1通过\n")


def test_pipeline_with_tuple_result():
    """测试 Pipeline 中任务返回元组的情况"""
    print("=" * 50)
    print("测试2: Pipeline 返回元组的情况")
    print("=" * 50)

    job1 = Job(return_tuple)
    job2 = Job(combine)

    pipeline = Pipeline(job1, job2)
    pipeline.set_initial_params(5)

    # 5 -> return_tuple(5) -> (5, 10) -> combine(5, 10) -> 15
    result = pipeline.execute()
    print(f"最终结果: {result}")
    assert result == 15, f"期望 15, 实际 {result}"
    print("✓ 测试2通过\n")


def test_pipeline_single_task():
    """测试单个任务的 Pipeline"""
    print("=" * 50)
    print("测试3: 单个任务的 Pipeline")
    print("=" * 50)

    job1 = Job(add_one)
    pipeline = Pipeline(job1)
    pipeline.set_initial_params(10)

    result = pipeline.execute()
    print(f"最终结果: {result}")
    assert result == 11, f"期望 11, 实际 {result}"
    print("✓ 测试3通过\n")


def test_pipeline_context_manager():
    """测试 Pipeline 上下文管理器"""
    print("=" * 50)
    print("测试4: Pipeline 上下文管理器")
    print("=" * 50)

    job1 = Job(add_one)
    pipeline = Pipeline(job1)

    with pipeline:
        pipeline.set_initial_params(3)
        result = pipeline.execute()
        print(f"执行结果: {result}")

    # 测试重复提交应该抛出异常
    try:
        with pipeline:
            pass
        assert False, "应该抛出 RuntimeError"
    except RuntimeError as e:
        print(f"✓ 正确抛出异常: {e}")

    print("✓ 测试4通过\n")


def test_pipeline_empty():
    """测试空 Pipeline 应该抛出异常"""
    print("=" * 50)
    print("测试5: 空 Pipeline")
    print("=" * 50)

    pipeline = Pipeline()
    try:
        pipeline.execute()
        assert False, "应该抛出 ValueError"
    except ValueError as e:
        print(f"✓ 正确抛出异常: {e}")

    print("✓ 测试5通过\n")


def test_pipeline_add_task():
    """测试动态添加任务"""
    print("=" * 50)
    print("测试6: 动态添加任务")
    print("=" * 50)

    job1 = Job(add_one)
    job2 = Job(multiply_by_two)

    pipeline = Pipeline(job1)
    pipeline.add_task(job2)
    pipeline.set_initial_params(3)

    # 3 -> add_one(3) -> 4 -> multiply_by_two(4) -> 8
    result = pipeline.execute()
    print(f"最终结果: {result}")
    assert result == 8, f"期望 8, 实际 {result}"
    print("✓ 测试6通过\n")


if __name__ == '__main__':
    test_pipeline_basic()
    test_pipeline_with_tuple_result()
    test_pipeline_single_task()
    test_pipeline_context_manager()
    test_pipeline_empty()
    test_pipeline_add_task()

    print("=" * 50)
    print("所有测试通过!")
    print("=" * 50)
