"""
Pipeline 功能测试

测试 Pipeline 的顺序执行、结果传递等功能
使用单个加法函数，测试 Pipeline 的顺序执行和结果传递
"""
from job_hive.queue import RedisQueue
from job_hive import HiveWork
from job_hive.pipeline import Pipeline

# 初始化 Work
work = HiveWork(queue=RedisQueue(name="pipeline_test", host='localhost', password=''))


@work.delay_task()
def add_with_value(current_sum, add_value):
    """
    加法函数，用于 Pipeline 测试
    
    :param current_sum: 当前累加值（来自上一步的结果或初始值）
    :param add_value: 本次要加的值，默认 0
    :return: 新的累加值
    
    注意：在 Pipeline 中，current_sum 是自动传递的（上一步的返回值）
          add_value 是在创建任务时指定的固定值
    """
    result = current_sum + add_value
    print(f" {current_sum} + {add_value} = {result}")
    return result

if __name__ == '__main__':
    # 创建 Pipeline，每个步骤使用相同的函数但不同的加数值
    # 第一个参数（current_sum）是占位符，实际由 Pipeline 自动传递
    # 第二个参数（add_value）是每次要加的值
    pipeline = Pipeline(
        add_with_value(None, 10),   # 0 + 10
        add_with_value(None, 20),   # result + 20
        add_with_value(None, 30),   # result + 30
        add_with_value(None, 40),   # result + 40
        add_with_value(None, 50),   # result + 50
    )
    
    # 提交 Pipeline，传入初始参数
    work.pipeline_commit(pipeline, initial_input=0)
    
    # 启动 Worker 执行任务
    # Worker 会按顺序执行每个步骤，上一个的输出作为下一个的输入
    work.work(result_ttl=30)

