"""
Pipeline 功能测试

测试 Pipeline 的顺序执行、结果传递等功能
使用单个加法函数，测试 Pipeline 的顺序执行和结果传递
"""
import time
import sys
import os

# 添加项目根目录到路径
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from job_hive.queue import RedisQueue
from job_hive import HiveWork, PipelineStore
from job_hive.pipeline import Pipeline


# 初始化 Work（使用共享连接池）
queue = RedisQueue(name="pipeline_test", host='localhost', password='')
pipeline_store = PipelineStore(queue=queue)  # 共享 queue 的连接池
work = HiveWork(queue=queue, pipeline_store=pipeline_store)


@work.delay_task()
def add_with_value(current_sum, add_value):
    """
    加法函数，用于 Pipeline 测试
    
    :param current_sum: 当前累加值（来自上一步的结果或初始值）
    :param add_value: 本次要加的值
    :return: 新的累加值
    
    注意：在 Pipeline 中，current_sum 是自动传递的（上一步的返回值）
          add_value 是在创建任务时指定的固定值
    """
    result = current_sum + add_value
    print(f"Step: {current_sum} + {add_value} = {result}")
    return result


@work.delay_task()
def multiply_by(factor, multiplier):
    """
    乘法函数，用于 Pipeline 测试
    
    :param factor: 当前因子（来自上一步的结果或初始值）
    :param multiplier: 乘数
    :return: 乘积
    """
    result = factor * multiplier
    print(f"Step: {factor} * {multiplier} = {result}")
    return result


@work.delay_task()
def subtract_value(current_value, subtract_value):
    """
    减法函数，用于 Pipeline 测试
    
    :param current_value: 当前值（来自上一步的结果或初始值）
    :param subtract_value: 要减去的值
    :return: 差值
    """
    result = current_value - subtract_value
    print(f"Step: {current_value} - {subtract_value} = {result}")
    return result


def execute_pipeline_job(work, executor, job, pipeline_id):
    """
    执行单个 pipeline 任务
    """
    # 准备任务（设置输入参数）
    if pipeline_id:
        job = work._prepare_pipeline_job(job, pipeline_id)
    
    print(f"执行任务 {job.job_id}...")
    
    # 执行任务
    future = executor.submit(job)
    result = future.result()
    
    # 更新任务状态
    job.query["result"] = str(result)
    job.query["status"] = "success"
    job.query["ended_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
    work._queue.update_status(job)
    
    # 处理 Pipeline 下一步
    if pipeline_id:
        work._handle_pipeline_next(pipeline_id, result, 30)
    
    print(f"任务完成，结果: {result}")
    return result


def test_simple_pipeline():
    """
    测试简单的 Pipeline：加法链
    初始值 0 -> +10 -> +20 -> +30 = 60
    """
    print("\n=== 测试简单 Pipeline (加法链) ===")
    
    # 创建 Pipeline，每个步骤使用相同的函数但不同的加数值
    # 第一个参数（current_sum）是占位符，实际由 Pipeline 自动传递
    # 第二个参数（add_value）是每次要加的值
    pipeline = Pipeline(
        add_with_value(None, 10),   # 0 + 10 = 10
        add_with_value(None, 20),   # 10 + 20 = 30
        add_with_value(None, 30),   # 30 + 30 = 60
    )
    
    # 提交 Pipeline，传入初始参数
    work.pipeline_commit(pipeline, initial_input=0)
    print(f"Pipeline ID: {pipeline.pipeline_id}")
    print(f"Pipeline 任务数: {len(pipeline)}")
    
    # 启动 Worker 执行任务（只执行一次，用于测试）
    print("开始执行 Pipeline...")
    
    # 模拟 work 方法的执行逻辑（单次执行版本）
    from concurrent.futures import ProcessPoolExecutor
    
    # 获取 pipeline 中的所有 job
    jobs = list(pipeline.jobs)
    
    with ProcessPoolExecutor(max_workers=1) as executor:
        for job in jobs:
            # 检查是否是 Pipeline 任务
            pipeline_id = work._get_pipeline_id_for_job(job.job_id)
            execute_pipeline_job(work, executor, job, pipeline_id)
    
    # 获取 Pipeline 结果
    pipeline_data = work.get_pipeline(pipeline.pipeline_id)
    if pipeline_data:
        import pickle
        result = pickle.loads(pipeline_data.get("result", b'')) if pipeline_data.get("result") else None
        print(f"Pipeline 最终结果: {result}")
        assert result == 60, f"期望结果是 60，实际得到 {result}"
        print("✓ 测试通过！")
    else:
        print("✗ 无法获取 Pipeline 数据")


def test_mixed_pipeline():
    """
    测试混合操作的 Pipeline：
    初始值 5 -> *3 -> +10 -> -5 = 20
    """
    print("\n=== 测试混合 Pipeline (乘->加->减) ===")
    
    pipeline = Pipeline(
        multiply_by(None, 3),       # 5 * 3 = 15
        add_with_value(None, 10),   # 15 + 10 = 25
        subtract_value(None, 5),    # 25 - 5 = 20
    )
    
    work.pipeline_commit(pipeline, initial_input=5)
    print(f"Pipeline ID: {pipeline.pipeline_id}")
    
    # 执行 Pipeline
    from concurrent.futures import ProcessPoolExecutor
    
    jobs = list(pipeline.jobs)
    
    with ProcessPoolExecutor(max_workers=1) as executor:
        for job in jobs:
            pipeline_id = work._get_pipeline_id_for_job(job.job_id)
            execute_pipeline_job(work, executor, job, pipeline_id)
    
    # 验证结果
    pipeline_data = work.get_pipeline(pipeline.pipeline_id)
    if pipeline_data:
        import pickle
        result = pickle.loads(pipeline_data.get("result", b'')) if pipeline_data.get("result") else None
        print(f"Pipeline 最终结果: {result}")
        assert result == 20, f"期望结果是 20，实际得到 {result}"
        print("✓ 测试通过！")


def test_single_job_pipeline():
    """
    测试单个任务的 Pipeline
    """
    print("\n=== 测试单任务 Pipeline ===")
    
    pipeline = Pipeline(
        add_with_value(None, 100),  # 10 + 100 = 110
    )
    
    work.pipeline_commit(pipeline, initial_input=10)
    
    from concurrent.futures import ProcessPoolExecutor
    
    jobs = list(pipeline.jobs)
    
    with ProcessPoolExecutor(max_workers=1) as executor:
        for job in jobs:
            pipeline_id = work._get_pipeline_id_for_job(job.job_id)
            execute_pipeline_job(work, executor, job, pipeline_id)
    
    pipeline_data = work.get_pipeline(pipeline.pipeline_id)
    if pipeline_data:
        import pickle
        result = pickle.loads(pipeline_data.get("result", b'')) if pipeline_data.get("result") else None
        print(f"Pipeline 最终结果: {result}")
        assert result == 110, f"期望结果是 110，实际得到 {result}"
        print("✓ 测试通过！")


def test_pipeline_with_context_manager():
    """
    测试使用上下文管理器的 Pipeline
    """
    print("\n=== 测试上下文管理器 Pipeline ===")
    
    # 使用 with 语句
    with Pipeline(
        add_with_value(None, 5),
        add_with_value(None, 5),
    ) as pipeline:
        work.pipeline_commit(pipeline, initial_input=0)
        print(f"Pipeline ID: {pipeline.pipeline_id}")
        print(f"Pipeline locked in context: {pipeline.lock}")
    
    # 执行
    from concurrent.futures import ProcessPoolExecutor
    
    jobs = list(pipeline.jobs)
    
    with ProcessPoolExecutor(max_workers=1) as executor:
        for job in jobs:
            pipeline_id = work._get_pipeline_id_for_job(job.job_id)
            execute_pipeline_job(work, executor, job, pipeline_id)
    
    pipeline_data = work.get_pipeline(pipeline.pipeline_id)
    if pipeline_data:
        import pickle
        result = pickle.loads(pipeline_data.get("result", b'')) if pipeline_data.get("result") else None
        print(f"Pipeline 最终结果: {result}")
        assert result == 10, f"期望结果是 10，实际得到 {result}"
        print("✓ 测试通过！")


def test_shared_connection_pool():
    """
    测试共享连接池功能
    验证 PipelineStore 和 RedisQueue 使用同一个连接池
    """
    print("\n=== 测试共享连接池 ===")
    
    # 创建新的 RedisQueue
    shared_queue = RedisQueue(name="shared_test", host='localhost', password='')
    
    # 创建 PipelineStore，共享连接池
    shared_store = PipelineStore(queue=shared_queue)
    
    # 验证它们使用同一个连接池
    assert shared_queue._pool is shared_store._pool, "连接池应该是同一个对象"
    print(f"RedisQueue 连接池 ID: {id(shared_queue._pool)}")
    print(f"PipelineStore 连接池 ID: {id(shared_store._pool)}")
    print("✓ 连接池共享成功！")
    
    # 测试功能正常
    pipeline = Pipeline(
        add_with_value(None, 1),
    )
    pipeline.set_initial_input(0)
    
    shared_store.save(pipeline)
    data = shared_store.get(pipeline.pipeline_id)
    assert data is not None, "应该能获取到 Pipeline 数据"
    
    # 清理
    shared_store.delete(pipeline.pipeline_id)
    print("✓ 共享连接池功能测试通过！")


def test_independent_connection_pool():
    """
    测试独立连接池功能
    验证 PipelineStore 可以独立配置连接
    """
    print("\n=== 测试独立连接池 ===")
    
    # 创建独立的 PipelineStore
    independent_store = PipelineStore(
        host='localhost',
        port=6379,
        db=0,
        password=''
    )
    
    # 测试功能正常
    pipeline = Pipeline(
        add_with_value(None, 1),
    )
    pipeline.set_initial_input(0)
    
    independent_store.save(pipeline)
    data = independent_store.get(pipeline.pipeline_id)
    assert data is not None, "应该能获取到 Pipeline 数据"
    
    # 清理
    independent_store.delete(pipeline.pipeline_id)
    independent_store.close()
    print("✓ 独立连接池功能测试通过！")


if __name__ == '__main__':
    try:
        # 清空队列，确保测试环境干净
        work._queue.clear()
        
        # 运行测试
        test_simple_pipeline()
        test_mixed_pipeline()
        test_single_job_pipeline()
        test_pipeline_with_context_manager()
        test_shared_connection_pool()
        test_independent_connection_pool()
        
        print("\n" + "="*50)
        print("所有测试通过！✓")
        print("="*50)
        
    except Exception as e:
        print(f"\n✗ 测试失败: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
