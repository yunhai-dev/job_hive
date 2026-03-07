"""
Pipeline 执行器模块
用于在 worker 端执行序列化的 pipeline
"""
from typing import Any

from job_hive.pipeline import Pipeline
from job_hive.utils import import_attribute


def execute_pipeline(serialized_pipeline: bytes) -> Any:
    """
    执行序列化的 pipeline

    Args:
        serialized_pipeline: 序列化后的 pipeline 数据

    Returns:
        pipeline 执行结果
    """
    pipeline = Pipeline.deserialize(serialized_pipeline)
    tasks = pipeline.tasks

    if not tasks:
        raise ValueError("Pipeline has no tasks to execute")

    result = None
    for i, task in enumerate(tasks):
        if i == 0:
            # 第一个任务：使用初始参数
            args = pipeline._initial_args or ()
            kwargs = pipeline._initial_kwargs or {}
            result = _execute_job(task, *args, **kwargs)
        else:
            # 后续任务：使用上一个任务的返回值作为参数
            if isinstance(result, tuple):
                result = _execute_job(task, *result)
            else:
                result = _execute_job(task, result)

    return result


def _execute_job(job, *args, **kwargs) -> Any:
    """
    Execute a job with the given arguments.
    """
    func = import_attribute(job.func)
    if hasattr(func, '__wrapped__'):
        func = func.__wrapped__
    return func(*args, **kwargs)
