from job_hive import Job, Pipeline
from unittest.mock import Mock, MagicMock
from job_hive.utils import import_attribute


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
    # Create mock work object
    work = Mock()
    
    # Track job submissions
    submitted_jobs = []
    
    def mock_push(func, *args, **kwargs):
        job_id = f"job_{len(submitted_jobs)}"
        submitted_jobs.append({
            'job_id': job_id,
            'func': func,
            'args': args,
            'kwargs': kwargs
        })
        return job_id
    
    def mock_wait(job_id):
        # Find the job and execute it
        job = next((j for j in submitted_jobs if j['job_id'] == job_id), None)
        if job:
            # Import the function from its string path
            func = import_attribute(job['func'])
            result = func(*job['args'], **job['kwargs'])
            # Create mock job object with result
            mock_job = Mock()
            mock_job.status.value = 'success'
            mock_job.result = result
            return mock_job
        return None
    
    work.push = mock_push
    work.wait = mock_wait
    
    # Create pipeline with delay_task style jobs
    pipeline = Pipeline(
        Job(step1),
        Job(step2),
        Job(step3),
    )
    
    print('Executing pipeline...')
    result = pipeline.execute(work, 5)
    print('Pipeline result:', result)
    print('Expected result:', ((5 * 2) + 10) * 3)
    print('Test passed:', result == ((5 * 2) + 10) * 3)
