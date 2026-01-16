from job_hive.queue import RedisQueue
from job_hive import HiveWork, Job, Pipeline
import threading
import time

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


def run_worker():
    print('Starting worker...')
    work.work(prefetching=1, waiting=1, concurrent=1, result_ttl=30)


if __name__ == '__main__':
    # Start worker in background thread
    worker_thread = threading.Thread(target=run_worker, daemon=True)
    worker_thread.start()
    
    # Wait for worker to start
    time.sleep(2)
    
    # Create and submit pipeline
    pipeline = Pipeline(
        step1(),
        step2(),
        step3(),
    )
    
    print('Submitting pipeline...')
    result = work.pipeline_commit(pipeline, 5)
    print('Pipeline result:', result)
    print('Expected result:', ((5 * 2) + 10) * 3)
