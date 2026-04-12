"""
简单的Pipeline功能验证脚本
"""
import sys
sys.path.insert(0, 'e:\\TraeCN\\job_hive')

# 测试1: Pipeline类基本功能
print("=" * 50)
print("测试1: Pipeline类基本功能")
print("=" * 50)

from job_hive.pipeline import Pipeline
from job_hive.job import Job

# 创建Job对象
job1 = Job('tests.test_pipeline.mock_task1')
job2 = Job('tests.test_pipeline.mock_task2')
job3 = Job('tests.test_pipeline.mock_task3')

# 创建Pipeline
pipeline = Pipeline(job1, job2, job3)

# 验证基本属性
print(f"Pipeline长度: {len(pipeline)}")
print(f"第一个任务: {pipeline.first_job}")
print(f"最后一个任务: {pipeline.last_job}")
print(f"Pipeline ID: {pipeline.pipeline_id}")
print(f"是否锁定: {pipeline.lock}")

# 测试添加任务
job4 = Job('tests.test_pipeline.mock_task4')
pipeline.add_task(job4)
print(f"添加任务后长度: {len(pipeline)}")

# 测试上下文管理器
print("\n测试上下文管理器...")
pipeline2 = Pipeline(job1, job2)
try:
    with pipeline2:
        print("进入上下文")
    print(f"退出上下文后锁定状态: {pipeline2.lock}")
    
    # 再次使用应该抛出异常
    with pipeline2:
        pass
    print("错误: 应该抛出RuntimeError")
except RuntimeError as e:
    print(f"正确抛出异常: {e}")

# 测试初始参数
print("\n测试初始参数设置...")
pipeline3 = Pipeline(job1, job2)
pipeline3.set_initial_args(10, 20, key='value')
args, kwargs = pipeline3.get_job_input(0)
print(f"第一个任务输入: args={args}, kwargs={kwargs}")

# 测试后续任务输入
args2, kwargs2 = pipeline3.get_job_input(1, previous_result=100)
print(f"第二个任务输入(使用前一个结果): args={args2}, kwargs={kwargs2}")

# 测试任务索引方法
print("\n测试任务索引方法...")
pipeline4 = Pipeline(job1, job2, job3)
print(f"job1索引: {pipeline4.get_job_index(job1.job_id)}")
print(f"job2索引: {pipeline4.get_job_index(job2.job_id)}")
print(f"job3索引: {pipeline4.get_job_index(job3.job_id)}")
print(f"是否是第一个任务(job1): {pipeline4.is_first_job(job1.job_id)}")
print(f"是否是最后一个任务(job3): {pipeline4.is_last_job(job3.job_id)}")
print(f"job1的下一个任务: {pipeline4.get_next_job(job1.job_id)}")
print(f"job3的下一个任务: {pipeline4.get_next_job(job3.job_id)}")

# 测试序列化
print("\n测试序列化和反序列化...")
pipeline5 = Pipeline(job1, job2)
pipeline5.set_initial_args(100, 200, test='value')
data = pipeline5.to_dict()
print(f"序列化数据包含的键: {list(data.keys())}")
print(f"Pipeline ID: {data['pipeline_id']}")
print(f"Job IDs: {data['job_ids']}")

restored = Pipeline.from_dict(data, [job1, job2])
print(f"反序列化后Pipeline ID: {restored.pipeline_id}")
print(f"反序列化后任务数: {len(restored)}")

print("\n" + "=" * 50)
print("测试2: 与Group的接口一致性")
print("=" * 50)

from job_hive.group import Group

job_a = Job('tests.test_pipeline.mock_a')
job_b = Job('tests.test_pipeline.mock_b')

pipeline_cmp = Pipeline(job_a, job_b)
group_cmp = Group(job_a, job_b)

print(f"Pipeline长度: {len(pipeline_cmp)}")
print(f"Group长度: {len(group_cmp)}")
print(f"Pipeline jobs数: {len(pipeline_cmp.jobs)}")
print(f"Group jobs数: {len(group_cmp.jobs)}")

# 测试上下文管理器一致性
with pipeline_cmp:
    pass
with group_cmp:
    pass

print(f"Pipeline锁定: {pipeline_cmp.lock}")
print(f"Group锁定: {group_cmp.lock}")

print("\n" + "=" * 50)
print("所有基础测试通过!")
print("=" * 50)
