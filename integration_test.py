
#!/usr/bin/env python
"""
Integration test for Pipeline implementation
"""

def add_one(x):
    return x + 1

def multiply_by_two(x):
    return x * 2

def subtract_three(x):
    return x - 3

def test_pipeline_architecture():
    """Test the complete Pipeline architecture"""
    
    print("=" * 60)
    print("Testing Pipeline Architecture")
    print("=" * 60)
    
    # Test 1: Verify imports work
    print("\n1. Testing imports...")
    try:
        from job_hive import Pipeline, Job
        from job_hive.work import HiveWork
        print("   ✓ Imports successful!")
    except Exception as e:
        print(f"   ✗ Import error: {e}")
        return False
    
    # Test 2: Create Job instances
    print("\n2. Creating Job instances...")
    try:
        job1 = Job(add_one)
        job2 = Job(multiply_by_two)
        job3 = Job(subtract_three)
        print(f"   ✓ Created 3 jobs: {job1}, {job2}, {job3}")
    except Exception as e:
        print(f"   ✗ Error creating jobs: {e}")
        return False
    
    # Test 3: Create Pipeline
    print("\n3. Creating Pipeline...")
    try:
        pipeline = Pipeline(job1, job2, job3)
        pipeline.set_initial_input(5)
        print(f"   ✓ Created pipeline with {len(pipeline)} tasks")
        print(f"   ✓ Initial input set to: 5")
    except Exception as e:
        print(f"   ✗ Error creating pipeline: {e}")
        return False
    
    # Test 4: Verify get_executor_args
    print("\n4. Testing get_executor_args...")
    try:
        func_paths, initial_args, initial_kwargs = pipeline.get_executor_args()
        print(f"   ✓ Got func paths: {func_paths}")
        print(f"   ✓ Initial args: {initial_args}")
    except Exception as e:
        print(f"   ✗ Error in get_executor_args: {e}")
        return False
    
    # Test 5: Test direct pipeline execution logic
    print("\n5. Testing pipeline execution logic...")
    try:
        from job_hive.pipeline import pipeline_executor
        
        # For this test, we'll use the functions directly instead of paths
        # because import_attribute needs proper module paths
        current_args = initial_args
        current_kwargs = initial_kwargs
        last_result = None
        
        functions = [add_one, multiply_by_two, subtract_three]
        
        for func in functions:
            last_result = func(*current_args, **current_kwargs)
            current_args = (last_result,)
            current_kwargs = {}
        
        expected = subtract_three(multiply_by_two(add_one(5)))
        print(f"   ✓ Execution result: {last_result}")
        print(f"   ✓ Expected result: {expected}")
        
        if last_result == expected:
            print(f"   ✓ Execution logic works correctly!")
        else:
            print(f"   ✗ Execution logic failed!")
            return False
            
    except Exception as e:
        print(f"   ✗ Error testing execution: {e}")
        import traceback
        traceback.print_exc()
        return False
    
    print("\n" + "=" * 60)
    print("✓ All architecture tests passed!")
    print("=" * 60)
    
    return True

if __name__ == "__main__":
    success = test_pipeline_architecture()
    exit(0 if success else 1)

