"""
集成测试：验证 Pipeline 功能在 Redis 环境下的工作情况
"""
import sys
import time
import threading
sys.path.insert(0, '/home/james/project/job_hive')

from job_hive.queue import RedisQueue
from job_hive import HiveWork, Pipeline


# 使用本地 Redis（无密码）
work = HiveWork(queue=RedisQueue(name="pipeline_test", host='localhost', port=6379))


@work.delay_task()
def add_one(x):
    """给输入值加1"""
    result = x + 1
    print(f"[Task] add_one({x}) = {result}")
    return result


@work.delay_task()
def multiply_by_two(x):
    """将输入值乘以2"""
    result = x * 2
    print(f"[Task] multiply_by_two({x}) = {result}")
    return result


@work.delay_task()
def to_string(x):
    """将输入值转换为字符串"""
    result = f"Final Result: {x}"
    print(f"[Task] to_string({x}) = {result}")
    return result


@work.delay_task()
def return_tuple(x):
    """返回元组，用于测试多个参数传递"""
    result = (x, x * 2)
    print(f"[Task] return_tuple({x}) = {result}")
    return result


@work.delay_task()
def combine(a, b):
    """合并两个参数"""
    result = a + b
    print(f"[Task] combine({a}, {b}) = {result}")
    return result


def test_pipeline_basic():
    """测试基本 Pipeline 功能"""
    print("=" * 60)
    print("测试1: 基本 Pipeline 功能（3个任务顺序执行）")
    print("预期流程: 5 -> add_one(5)=6 -> multiply_by_two(6)=12 -> to_string(12)='Final Result: 12'")
    print("=" * 60)

    # 清理队列
    work._queue.clear()

    # 创建 Pipeline
    pipeline = Pipeline(
        add_one(0),
        multiply_by_two(0),
        to_string(0),
    )

    # 提交 Pipeline，初始参数为 5
    work.pipeline_commit(pipeline, 5)
    print(f"[Info] Pipeline 已提交，队列中有 {len(work)} 个任务")

    # 启动 worker 处理任务（在后台线程运行）
    def run_worker():
        try:
            work.work(prefetching=1, waiting=1, result_ttl=30)
        except Exception as e:
            print(f"[Worker] 停止: {e}")

    worker_thread = threading.Thread(target=run_worker, daemon=True)
    worker_thread.start()

    # 等待任务完成
    time.sleep(5)

    print(f"[Info] 测试完成，队列中剩余 {len(work)} 个任务")
    print()


def test_pipeline_with_tuple():
    """测试返回元组的 Pipeline"""
    print("=" * 60)
    print("测试2: Pipeline 返回元组自动展开")
    print("预期流程: 5 -> return_tuple(5)=(5,10) -> combine(5,10)=15")
    print("=" * 60)

    # 清理队列
    work._queue.clear()

    # 创建 Pipeline
    pipeline = Pipeline(
        return_tuple(0),
        combine(0, 0),
    )

    # 提交 Pipeline
    work.pipeline_commit(pipeline, 5)
    print(f"[Info] Pipeline 已提交，队列中有 {len(work)} 个任务")

    # 等待任务完成
    time.sleep(5)

    print(f"[Info] 测试完成，队列中剩余 {len(work)} 个任务")
    print()


def test_pipeline_single_task():
    """测试单个任务的 Pipeline"""
    print("=" * 60)
    print("测试3: 单个任务的 Pipeline")
    print("预期流程: 10 -> add_one(10)=11")
    print("=" * 60)

    # 清理队列
    work._queue.clear()

    # 创建 Pipeline
    pipeline = Pipeline(add_one(0))

    # 提交 Pipeline
    work.pipeline_commit(pipeline, 10)
    print(f"[Info] Pipeline 已提交，队列中有 {len(work)} 个任务")

    # 等待任务完成
    time.sleep(3)

    print(f"[Info] 测试完成，队列中剩余 {len(work)} 个任务")
    print()


def test_pipeline_reuse_protection():
    """测试 Pipeline 重复提交保护"""
    print("=" * 60)
    print("测试4: Pipeline 重复提交保护")
    print("=" * 60)

    pipeline = Pipeline(add_one(0))

    # 第一次提交
    work.pipeline_commit(pipeline, 5)
    print("[Info] 第一次提交成功")

    # 第二次提交应该失败
    try:
        work.pipeline_commit(pipeline, 5)
        print("[Error] 第二次提交应该失败！")
    except RuntimeError as e:
        print(f"[Success] 正确阻止重复提交: {e}")

    print()


if __name__ == '__main__':
    print("\n" + "=" * 60)
    print("Pipeline Redis 集成测试")
    print("=" * 60 + "\n")

    try:
        test_pipeline_basic()
        test_pipeline_with_tuple()
        test_pipeline_single_task()
        test_pipeline_reuse_protection()

        print("=" * 60)
        print("所有测试完成！")
        print("=" * 60)
    except Exception as e:
        print(f"[Error] 测试失败: {e}")
        import traceback
        traceback.print_exc()
    finally:
        # 清理队列
        work._queue.clear()
        print("[Info] 队列已清理")
