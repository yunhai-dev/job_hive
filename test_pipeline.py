
#!/usr/bin/env python
"""
Test script to verify Pipeline implementation
"""

def test_pipeline():
    """Test basic Pipeline functionality"""
    
    # Import the necessary modules and test functions
    from job_hive import Pipeline, Job
    from test_pipeline_module import add_one, multiply_by_two, subtract_three
    
    # Create delay tasks
    delay_task1 = Job(add_one)
    delay_task2 = Job(multiply_by_two)
    delay_task3 = Job(subtract_three)
    
    # Create pipeline
    pipeline = Pipeline(delay_task1, delay_task2, delay_task3)
    
    # Set initial input
    pipeline.set_initial_input(5)
    
    print("Pipeline created successfully!")
    print(f"Number of tasks in pipeline: {len(pipeline)}")
    print("Tasks:")
    for job in pipeline.jobs:
        print(f"  - {job}")
    
    # Test the executor
    from job_hive.pipeline import pipeline_executor
    func_paths, initial_args, initial_kwargs = pipeline.get_executor_args()
    
    print(f"\nTesting pipeline execution with initial input: {initial_args}")
    print(f"Function paths: {func_paths}")
    
    result = pipeline_executor(func_paths, *initial_args, **initial_kwargs)
    
    expected = subtract_three(multiply_by_two(add_one(5)))
    print(f"Result: {result}")
    print(f"Expected: {expected}")
    assert result == expected, f"Expected {expected}, got {result}"
    print("\n✓ Pipeline test passed!")
    
    return True

if __name__ == "__main__":
    test_pipeline()

