"""
调试 Pipeline 存储
"""
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pickle
from job_hive.queue import RedisQueue
from job_hive import HiveWork
from job_hive.pipeline import Pipeline

work = HiveWork(queue=RedisQueue(name="pipeline_test", host='localhost', password=''))

@work.delay_task()
def add_with_value(current_sum, add_value):
    result = current_sum + add_value
    print(f"Step: {current_sum} + {add_value} = {result}")
    return result

# 创建 Pipeline
pipeline = Pipeline(
    add_with_value(None, 10),
    add_with_value(None, 20),
)

# 提交 Pipeline
work.pipeline_commit(pipeline, initial_input=0)

# 检查存储的数据
pipeline_data = work.get_pipeline(pipeline.pipeline_id)
print(f"Pipeline ID: {pipeline.pipeline_id}")
print(f"Pipeline data: {pipeline_data}")

if pipeline_data:
    initial_input = pipeline_data.get("initial_input")
    print(f"initial_input raw: {initial_input}")
    print(f"initial_input type: {type(initial_input)}")
    if initial_input:
        try:
            value = pickle.loads(initial_input)
            print(f"initial_input unpickled: {value}")
        except Exception as e:
            print(f"Failed to unpickle: {e}")
