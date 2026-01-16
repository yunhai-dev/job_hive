from job_hive import Job, Pipeline


def step1(x):
    print('Step 1: x =', x)
    return x * 2


def step2(x):
    print('Step 2: x =', x)
    return x + 10


def step3(x):
    print('Step 3: x =', x)
    return x * 3


if __name__ == '__main__':
    pipeline = Pipeline(
        Job(step1),
        Job(step2),
        Job(step3),
    )
    
    pipeline_job = pipeline.create_pipeline_job(5)
    print('Pipeline job created:', pipeline_job)
    print('Pipeline job ID:', pipeline_job.job_id)
    print('Pipeline job func:', pipeline_job.func)
    
    result = pipeline_job()
    print('Pipeline result:', result)
    print('Expected result:', ((5 * 2) + 10) * 3)
