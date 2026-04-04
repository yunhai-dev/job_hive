"""
Test Pipeline in a real-world scenario where task functions
are defined at module level (not nested inside other functions).
"""
import sys
import os

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from job_hive import HiveWork, Pipeline
from job_hive.pipeline import _execute_pipeline


# ========================================
# Module-level task functions (REAL SCENARIO)
# ========================================
def task_add_one(x):
    """Module-level task function: add one"""
    return x + 1


def task_multiply_by_two(x):
    """Module-level task function: multiply by two"""
    return x * 2


def task_square(x):
    """Module-level task function: square"""
    return x ** 2


def test_real_scenario():
    """Test Pipeline with module-level functions"""
    
    print("=== Real Scenario Pipeline Test ===\n")
    print("Testing with module-level task functions (real-world usage)\n")
    
    # 1. 创建 job specs - 注意函数路径是模块级别的
    job_specs = [
        ('tests.test_pipeline_real_scenario.task_add_one', (), {}),
        ('tests.test_pipeline_real_scenario.task_multiply_by_two', (), {}),
        ('tests.test_pipeline_real_scenario.task_square', (), {})
    ]
    
    initial_args = (5,)
    initial_kwargs = {}
    
    print(f"Job specs created with module-level functions")
    print(f"Initial input: {initial_args}\n")
    
    # 2. 直接执行 pipeline
    print("Executing _execute_pipeline directly...")
    result = _execute_pipeline(job_specs, initial_args, initial_kwargs)
    
    print(f"\n✅ Execution complete!")
    print(f"   Pipeline: 5 → +1 → *2 → ^2")
    print(f"   Expected: ((5 + 1) * 2) ^ 2 = 144")
    print(f"   Actual:   {result}")
    
    assert result == 144, f"Expected 144, got {result}"
    
    print("\n🎉 Pipeline works perfectly with module-level functions!")
    print("\n📝 NOTE:")
    print("   In real usage, you should always define your task functions")
    print("   at module level (not nested inside other functions), just")
    print("   like task_add_one(), task_multiply_by_two(), etc. in this test.")


if __name__ == '__main__':
    test_real_scenario()
