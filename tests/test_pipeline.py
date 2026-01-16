from job_hive.queue import RedisQueue
from job_hive import HiveWork, Job, Pipeline

work = HiveWork(queue=RedisQueue(name="test", host='192.168.11.157', password='yunhai'))


@work.delay_task()
def step1(x):
    print('Step 1: x =', x)
    return x * 2


@work.delay_task()
def step2(x):
    print('Step 2: x =', x)
    return x + 10


@work.delay_task()
def step3(x):
    print('Step 3: x =', x)
    return x * 3


if __name__ == '__main__':
    pipeline = Pipeline(
        step1(),
        step2(),
        step3(),
    )
    
    result = work.pipeline_commit(pipeline, 5)
    print('Pipeline result:', result)
    print('Expected result:', ((5 * 2) + 10) * 3)
