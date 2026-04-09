from job_hive.queue import RedisQueue
from job_hive import HiveWork, Job, Pipeline

work = HiveWork(queue=RedisQueue(name="test_pipeline", host='192.168.11.157', password='yunhai'))


@work.delay_task()
def step1(data):
    """第一步：将输入数据转换为大写"""
    print(f'Step 1: 处理输入 {data}')
    result = str(data).upper()
    print(f'Step 1: 输出 {result}')
    return result


@work.delay_task()
def step2(data):
    """第二步：在数据前后添加标记"""
    print(f'Step 2: 处理输入 {data}')
    result = f"[MARKED: {data}]"
    print(f'Step 2: 输出 {result}')
    return result


@work.delay_task()
def step3(data):
    """第三步：计算数据长度"""
    print(f'Step 3: 处理输入 {data}')
    result = len(str(data))
    print(f'Step 3: 输出 {result}')
    return result


@work.delay_task()
def step4(data):
    """第四步：生成最终报告"""
    print(f'Step 4: 处理输入 {data}')
    result = f"Final result is {data}"
    print(f'Step 4: 输出 {result}')
    return result


if __name__ == '__main__':
    # 创建 pipeline：step1 -> step2 -> step3 -> step4
    # 预期执行流程：
    # 1. step1("hello") -> "HELLO"
    # 2. step2("HELLO") -> "[MARKED: HELLO]"
    # 3. step3("[MARKED: HELLO]") -> 17
    # 4. step4(17) -> "Final result is 17"
    
    pipeline = Pipeline(
        step1("hello"),
        step2(),
        step3(),
        step4(),
    )
    
    work.pipeline_commit(pipeline)
    print(f"Pipeline committed: {pipeline.pipeline_id}")
    print(f"Jobs in pipeline: {len(pipeline)}")
    
    # 启动 worker 处理任务
    work.work(result_ttl=30)