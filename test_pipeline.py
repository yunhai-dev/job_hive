#!/usr/bin/env python3
"""
Test script for Pipeline functionality.
"""
import time
from job_hive import HiveWork, Pipeline
from job_hive.queue.redis_queue import RedisQueue


# Define some test functions
def add_one(x):
    """Add one to the input."""
    result = x + 1
    print(f"add_one({x}) = {result}")
    return result


def multiply_by_two(x):
    """Multiply the input by two."""
    result = x * 2
    print(f"multiply_by_two({x}) = {result}")
    return result


def subtract_three(x):
    """Subtract three from the input."""
    result = x - 3
    print(f"subtract_three({x}) = {result}")
    return result


def string_pipeline_test(text):
    """Process a string through the pipeline."""
    result = text.upper()
    print(f"string_pipeline_test({text}) = {result}")
    return result


def add_prefix(text):
    """Add a prefix to the string."""
    result = f"PREFIX: {text}"
    print(f"add_prefix({text}) = {result}")
    return result


def main():
    # Create a Redis queue
    queue = RedisQueue(name="test_pipeline_queue", host="localhost", port=6379, db=0)

    # Clear the queue for testing
    queue.clear()

    # Create a HiveWork instance
    work = HiveWork(queue)

    print("=== Test 1: Number Pipeline ===")
    # Create jobs using delay_task
    @work.delay_task()
    def job1(x):
        return add_one(x)

    @work.delay_task()
    def job2(x):
        return multiply_by_two(x)

    @work.delay_task()
    def job3(x):
        return subtract_three(x)

    # Create a pipeline: (x + 1) * 2 - 3
    # With x = 5: (5 + 1) * 2 - 3 = 12 - 3 = 9
    with Pipeline(job1(5), job2(), job3()) as pipeline:
        work.pipeline_commit(pipeline)
        print(f"Pipeline committed with ID: {pipeline.pipeline_job.job_id}")

    print("\n=== Test 2: String Pipeline ===")

    @work.delay_task()
    def str_job1(text):
        return string_pipeline_test(text)

    @work.delay_task()
    def str_job2(text):
        return add_prefix(text)

    # Create a string pipeline: "hello" -> "HELLO" -> "PREFIX: HELLO"
    with Pipeline(str_job1("hello"), str_job2()) as str_pipeline:
        work.pipeline_commit(str_pipeline)
        print(f"String Pipeline committed with ID: {str_pipeline.pipeline_job.job_id}")

    print("\n=== Test 3: Verify Pipeline Structure ===")
    # Check if we can retrieve the pipeline from the queue
    pipeline_id = str_pipeline.pipeline_job.job_id
    retrieved_pipeline = queue.get_pipeline(pipeline_id)
    if retrieved_pipeline:
        print(f"Retrieved pipeline: {retrieved_pipeline}")
        print(f"Number of jobs in pipeline: {len(retrieved_pipeline)}")
        for i, job in enumerate(retrieved_pipeline.jobs):
            print(f"  Job {i + 1}: {job.job_id} - {job.func}")
    else:
        print("Failed to retrieve pipeline from queue")

    print("\n=== All tests completed ===")


if __name__ == "__main__":
    main()
