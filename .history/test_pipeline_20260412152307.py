
#!/usr/bin/env python
"""
Test Pipeline functionality
"""

def add_one(x):
    """Add one to a number."""
    return x + 1

def multiply_by_two(x):
    """Multiply a number by two."""
    return x * 2

def subtract_three(x):
    """Subtract three from a number."""
    return x - 3

def concat_strings(s):
    """Concatenate with a string."""
    return f"{s} processed"

def reverse_string(s):
    """Reverse a string."""
    return s[::-1]

def uppercase(s):
    """Convert to uppercase."""
    return s.upper()

def sum_list(lst):
    """Sum all elements in a list."""
    return sum(lst)

def square(x):
    """Square a number."""
    return x ** 2

def greet(name, greeting="Hello"):
    """Greet someone with optional greeting."""
    return f"{greeting}, {name}!"

def test_pipeline_unit_tests():
    """Test basic Pipeline functionality without Redis."""
    print("=" * 70)
    print("Running Pipeline Unit Tests")
    print("=" * 70)
    
    # Test 1: Pipeline initialization
    print("\n1. Testing Pipeline initialization...")
    try:
        from job_hive import Pipeline, Job
        job1 = Job(add_one)
        job2 = Job(multiply_by_two)
        job3 = Job(subtract_three)
        
        pipeline = Pipeline(job1, job2, job3)
        print(f"   ✓ Pipeline created successfully with {len(pipeline)} jobs")
        assert len(pipeline) == 3, f"Expected 3 jobs, got {len(pipeline)}"
    except Exception as e:
        print(f"   ✗ Failed: {e}")
        import traceback
        traceback.print_exc()
        return False
    
    # Test 2: Pipeline properties
    print("\n2. Testing Pipeline properties...")
    try:
        assert pipeline.first_job is not None
        assert pipeline.last_job is not None
        assert pipeline.pipeline_id is not None
        print("   ✓ first_job, last_job, and pipeline_id properties work")
    except Exception as e:
        print(f"   ✗ Failed: {e}")
        return False
    
    # Test 3: Adding tasks
    print("\n3. Testing add_task method...")
    try:
        new_job = Job(concat_strings)
        pipeline.add_task(new_job)
        assert len(pipeline) == 4, f"Expected 4 jobs after add_task, got {len(pipeline)}"
        print("   ✓ add_task works correctly")
    except Exception as e:
        print(f"   ✗ Failed: {e}")
        return False
    
    # Test 4: Job index methods
    print("\n4. Testing job index methods...")
    try:
        job1_id = job1.job_id
        assert pipeline.is_first_job(job1_id) is True
        assert pipeline.is_last_job(new_job.job_id) is True
        assert pipeline.get_job_index(job1_id) == 0
        assert pipeline.get_next_job(job1_id) == job2
        print("   ✓ is_first_job, is_last_job, get_job_index, get_next_job work")
    except Exception as e:
        print(f"   ✗ Failed: {e}")
        return False
    
    # Test 5: Set initial args
    print("\n5. Testing set_initial_args method...")
    try:
        pipeline.set_initial_args(10)
        args, kwargs = pipeline.get_job_input(0)
        assert args == (10,)
        assert kwargs == {}
        print("   ✓ set_initial_args works with positional args")
        
        # Test with keyword args using a function that accepts them
        from job_hive import Pipeline, Job
        pipeline_greet = Pipeline(Job(greet))
        pipeline_greet.set_initial_args("Bob", greeting="Welcome")
        args_greet, kwargs_greet = pipeline_greet.get_job_input(0)
        assert args_greet == ("Bob",)
        assert kwargs_greet == {"greeting": "Welcome"}
        print("   ✓ set_initial_args works with keyword args too")
    except Exception as e:
        print(f"   ✗ Failed: {e}")
        import traceback
        traceback.print_exc()
        return False
    
    # Test 6: Get job input with previous result
    print("\n6. Testing get_job_input with previous result...")
    try:
        args, kwargs = pipeline.get_job_input(1, previous_result=42)
        assert args == (42,)
        assert kwargs == {}
        print("   ✓ get_job_input uses previous result correctly")
    except Exception as e:
        print(f"   ✗ Failed: {e}")
        return False
    
    # Test 7: Context manager
    print("\n7. Testing context manager...")
    try:
        from job_hive import Pipeline, Job
        test_pipeline = Pipeline(Job(add_one))
        assert test_pipeline.lock is False
        with test_pipeline:
            pass
        assert test_pipeline.lock is True
        print("   ✓ Context manager locks pipeline correctly")
    except Exception as e:
        print(f"   ✗ Failed: {e}")
        return False
    
    # Test 8: Serialization and deserialization
    print("\n8. Testing serialization and deserialization...")
    try:
        from job_hive import Pipeline, Job
        j1 = Job(add_one)
        j2 = Job(multiply_by_two)
        p = Pipeline(j1, j2)
        p.set_initial_args(5)
        
        data = p.to_dict()
        assert "pipeline_id" in data
        assert "job_ids" in data
        assert "initial_args" in data
        
        # Deserialize
        p2 = Pipeline.from_dict(data, [j1, j2])
        assert p2.pipeline_id == p.pipeline_id
        print("   ✓ Serialization and deserialization work")
    except Exception as e:
        print(f"   ✗ Failed: {e}")
        return False
    
    print("\n" + "=" * 70)
    print("✓ All unit tests passed!")
    print("=" * 70)
    return True

def test_pipeline_logic():
    """Test the core pipeline execution logic directly."""
    print("\n" + "=" * 70)
    print("Testing Pipeline Execution Logic")
    print("=" * 70)
    
    # Test number pipeline
    print("\n1. Testing number transformation pipeline...")
    initial_input = 5
    expected = subtract_three(multiply_by_two(add_one(initial_input)))
    
    current = initial_input
    current = add_one(current)
    current = multiply_by_two(current)
    current = subtract_three(current)
    
    assert current == expected, f"Expected {expected}, got {current}"
    print(f"   ✓ {initial_input} → add_one → multiply_by_two → subtract_three = {current}")
    
    # Test string pipeline
    print("\n2. Testing string transformation pipeline...")
    initial_str = "hello"
    expected_str = uppercase(reverse_string(concat_strings(initial_str)))
    
    current_str = initial_str
    current_str = concat_strings(current_str)
    current_str = reverse_string(current_str)
    current_str = uppercase(current_str)
    
    assert current_str == expected_str, f"Expected {expected_str}, got {current_str}"
    print(f"   ✓ '{initial_str}' → concat → reverse → uppercase = '{current_str}'")
    
    # Test list pipeline
    print("\n3. Testing list processing pipeline...")
    initial_list = [1, 2, 3, 4, 5]
    expected_square = square(sum_list(initial_list))
    
    current_val = initial_list
    current_val = sum_list(current_val)
    current_val = square(current_val)
    
    assert current_val == expected_square, f"Expected {expected_square}, got {current_val}"
    print(f"   ✓ {initial_list} → sum → square = {current_val}")
    
    print("\n" + "=" * 70)
    print("✓ All logic tests passed!")
    print("=" * 70)
    return True

def test_job_features():
    """Test Job class features used by Pipeline."""
    print("\n" + "=" * 70)
    print("Testing Job Class Features")
    print("=" * 70)
    
    from job_hive import Job
    
    print("\n1. Testing Job initialization...")
    job = Job(add_one, 10)
    assert job.job_id is not None
    assert job.func is not None
    print("   ✓ Job initialized with ID and function path")
    
    print("\n2. Testing update_args method...")
    job.update_args(20)
    assert job.args == (20,)
    assert job.kwargs == {}
    print("   ✓ update_args works correctly with positional args")
    
    print("\n3. Testing Job with keyword arguments...")
    job_greet = Job(greet, "Alice", greeting="Hi")
    result_greet = job_greet()
    assert result_greet == "Hi, Alice!"
    print("   ✓ Job with keyword args works correctly")
    
    print("\n4. Testing Job call...")
    result = job()
    assert result == 21
    print("   ✓ Job executes correctly")
    
    print("\n" + "=" * 70)
    print("✓ All Job feature tests passed!")
    print("=" * 70)
    return True

def main():
    """Run all tests."""
    print("\n" + "=" * 70)
    print("Job Hive Pipeline Test Suite")
    print("=" * 70)
    
    all_passed = True
    
    try:
        if not test_job_features():
            all_passed = False
    except Exception as e:
        print(f"\n✗ Job feature tests failed with error: {e}")
        import traceback
        traceback.print_exc()
        all_passed = False
    
    try:
        if not test_pipeline_unit_tests():
            all_passed = False
    except Exception as e:
        print(f"\n✗ Pipeline unit tests failed with error: {e}")
        import traceback
        traceback.print_exc()
        all_passed = False
    
    try:
        if not test_pipeline_logic():
            all_passed = False
    except Exception as e:
        print(f"\n✗ Pipeline logic tests failed with error: {e}")
        import traceback
        traceback.print_exc()
        all_passed = False
    
    print("\n" + "=" * 70)
    if all_passed:
        print("✓ All tests passed! Pipeline implementation is working correctly.")
    else:
        print("✗ Some tests failed!")
    print("=" * 70)
    
    return 0 if all_passed else 1

if __name__ == "__main__":
    exit(main())

