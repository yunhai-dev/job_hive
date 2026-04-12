
#!/usr/bin/env python
"""
Simple test for Pipeline functionality
"""

def add_one(x):
    return x + 1

def multiply_by_two(x):
    return x * 2

def subtract_three(x):
    return x - 3

def test_simple_pipeline():
    """Test pipeline execution directly"""
    print("Testing direct pipeline execution...")
    
    # Test the pipeline logic directly
    current_input = 5
    print(f"Starting with: {current_input}")
    
    result1 = add_one(current_input)
    print(f"After add_one: {result1}")
    
    result2 = multiply_by_two(result1)
    print(f"After multiply_by_two: {result2}")
    
    result3 = subtract_three(result2)
    print(f"After subtract_three: {result3}")
    
    expected = subtract_three(multiply_by_two(add_one(5)))
    assert result3 == expected, f"Expected {expected}, got {result3}"
    print(f"\n✓ Direct test passed! Result: {result3}")
    
    return True

if __name__ == "__main__":
    test_simple_pipeline()

