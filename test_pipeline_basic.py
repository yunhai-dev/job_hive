#!/usr/bin/env python3
"""
Basic test script for Pipeline functionality without Redis.
"""
from job_hive import Pipeline
from job_hive.job import Job
from job_hive.pipeline import PipelineJob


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


def test_pipeline_creation():
    """Test creating a pipeline."""
    print("=== Test 1: Pipeline Creation ===")

    # Create jobs
    job1 = Job(add_one, 5)
    job2 = Job(multiply_by_two)
    job3 = Job(subtract_three)

    # Create pipeline
    pipeline = Pipeline(job1, job2, job3)

    print(f"Pipeline created: {pipeline}")
    print(f"Number of jobs: {len(pipeline)}")
    print(f"Pipeline job ID: {pipeline.pipeline_job.job_id}")

    for i, job in enumerate(pipeline.jobs):
        print(f"  Job {i + 1}: {job.job_id} - {job.func}")

    return pipeline


def test_pipeline_serialization():
    """Test pipeline serialization and deserialization."""
    print("\n=== Test 2: Pipeline Serialization ===")

    # Create jobs
    job1 = Job(add_one, 5)
    job2 = Job(multiply_by_two)

    # Create pipeline
    pipeline = Pipeline(job1, job2)
    pipeline_job = pipeline.pipeline_job

    # Serialize
    dumps_data = pipeline_job.dumps()
    print(f"Serialized pipeline: {dumps_data}")

    # Deserialize
    loaded_pipeline = PipelineJob._loads(dumps_data)
    print(f"Deserialized pipeline: {loaded_pipeline}")
    print(f"Number of jobs after deserialization: {len(loaded_pipeline)}")

    for i, job in enumerate(loaded_pipeline.jobs):
        print(f"  Job {i + 1}: {job.job_id} - {job.func}")
        print(f"    Args: {job._args}, Kwargs: {job._kwargs}")

    return loaded_pipeline


def test_pipeline_execution():
    """Test executing a pipeline manually."""
    print("\n=== Test 3: Pipeline Execution ===")

    # Create jobs
    job1 = Job(add_one, 5)  # 5 + 1 = 6
    job2 = Job(multiply_by_two)  # 6 * 2 = 12
    job3 = Job(subtract_three)  # 12 - 3 = 9

    # Create pipeline
    pipeline_job = PipelineJob(job1, job2, job3)

    # Execute pipeline using the execute method
    print("Executing pipeline: (5 + 1) * 2 - 3 = ?")
    result = pipeline_job.execute()

    print(f"Final result: {result}")
    assert result == 9, f"Expected 9, got {result}"
    print("✓ Pipeline execution test passed!")


def test_string_pipeline():
    """Test string pipeline."""
    print("\n=== Test 4: String Pipeline ===")

    # Create jobs
    job1 = Job(string_pipeline_test, "hello")  # "hello" -> "HELLO"
    job2 = Job(add_prefix)  # "HELLO" -> "PREFIX: HELLO"

    # Create pipeline
    pipeline_job = PipelineJob(job1, job2)

    # Execute pipeline
    print('Executing pipeline: "hello" -> UPPER -> PREFIX')
    result = pipeline_job.execute()

    print(f"Final result: {result}")
    assert result == "PREFIX: HELLO", f"Expected 'PREFIX: HELLO', got {result}"
    print("✓ String pipeline test passed!")


def test_pipeline_with_context_manager():
    """Test pipeline with context manager."""
    print("\n=== Test 5: Pipeline with Context Manager ===")

    job1 = Job(add_one, 10)
    job2 = Job(multiply_by_two)

    with Pipeline(job1, job2) as pipeline:
        # Now pipeline is a Pipeline object, access lock via pipeline_job
        print(f"Pipeline locked: {pipeline.pipeline_job.lock}")

    print(f"Pipeline locked after exit: {pipeline.pipeline_job.lock}")

    # Try to add task after commit (should raise error)
    try:
        pipeline.add_task(Job(subtract_three))
        print("✗ Should have raised RuntimeError")
    except RuntimeError as e:
        print(f"✓ Correctly raised RuntimeError: {e}")


def main():
    test_pipeline_creation()
    test_pipeline_serialization()
    test_pipeline_execution()
    test_string_pipeline()
    test_pipeline_with_context_manager()

    print("\n=== All tests completed successfully! ===")


if __name__ == "__main__":
    main()
