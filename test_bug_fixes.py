#!/usr/bin/env python3
"""
Test script for bug fixes.
"""
from job_hive import Pipeline, PipelineJob
from job_hive.job import Job


# Module-level functions for testing
def add_one(x):
    return x + 1


def multiply_by_two(x):
    return x * 2


def multiply_by_three(x):
    return x * 3


def return_tuple(x):
    return (x, 10)


def add_two(a, b):
    return a + b


def test_job_detail():
    """Test 1: Job.detail property"""
    print('=== Test 1: Job.detail property ===')

    def test_func(x):
        return x + 1

    job = Job(test_func, 5)
    detail = job.detail
    print(f'Job detail: {detail}')

    # Verify it contains expected fields
    assert '"job_id"' in detail
    assert '"func": "test_func"' in detail
    assert '"args": "(5,)"' in detail
    print('✓ Job.detail test passed!')


def test_pipeline_execution():
    """Test 2: Pipeline execution"""
    print('\n=== Test 2: Pipeline execution ===')

    job1 = Job(add_one, 5)
    job2 = Job(multiply_by_two)
    pipeline_job = PipelineJob(job1, job2)
    result = pipeline_job.execute()
    print(f'Pipeline result: {result}')
    assert result == 12, f'Expected 12, got {result}'
    print('✓ Pipeline execution test passed!')


def test_pipeline_with_tuple_result():
    """Test 3: Pipeline with tuple result"""
    print('\n=== Test 3: Pipeline with tuple result ===')

    job1 = Job(return_tuple, 5)
    job2 = Job(add_two)
    pipeline_job = PipelineJob(job1, job2)
    result = pipeline_job.execute()
    print(f'Pipeline result: {result}')
    assert result == 15, f'Expected 15, got {result}'
    print('✓ Pipeline with tuple result test passed!')


def test_pipeline_with_non_tuple_result():
    """Test 4: Pipeline with non-tuple result"""
    print('\n=== Test 4: Pipeline with non-tuple result ===')

    job1 = Job(add_one, 5)  # Returns 6
    job2 = Job(multiply_by_three)  # Should receive 6 and return 18
    pipeline_job = PipelineJob(job1, job2)
    result = pipeline_job.execute()
    print(f'Pipeline result: {result}')
    assert result == 18, f'Expected 18, got {result}'
    print('✓ Pipeline with non-tuple result test passed!')


def main():
    test_job_detail()
    test_pipeline_execution()
    test_pipeline_with_tuple_result()
    test_pipeline_with_non_tuple_result()
    print('\n=== All tests passed! ===')


if __name__ == "__main__":
    main()
