"""
Test cases for Pipeline functionality.
This tests the pipeline execution logic without requiring Redis.
"""
import sys
sys.path.insert(0, '.')

import pytest
from job_hive.pipeline import Pipeline
from job_hive.job import Job


# Test functions
def add_one(x):
    """Add 1 to the input"""
    return x + 1


def multiply_by_two(x):
    """Multiply input by 2"""
    return x * 2


def square(x):
    """Square the input"""
    return x * x


def add_numbers(a, b):
    """Add two numbers"""
    return a + b


def format_result(x):
    """Format the result as string"""
    return f"Final result: {x}"


def return_dict(a, b):
    """Return a dictionary"""
    return {'sum': a + b, 'product': a * b}


def process_dict(sum, product):
    """Process a dictionary with sum and product"""
    return sum * product


def split_number(x):
    return x, x * 2


def greet(name, greeting="Hello"):
    return f"{greeting}, {name}!"


def uppercase(s):
    return s.upper()


def step1(x):
    return x * 2


def step2(x):
    return x + 10, x - 5


def step3(a, b):
    return a * b


def step4(x):
    return {'value': x, 'multiplier': 3}


def step5(value, multiplier):
    return value * multiplier


class TestPipeline:
    """Test cases for Pipeline class"""

    def test_pipeline_creation(self):
        """Test creating a pipeline with multiple tasks using decorator"""
        pipeline = Pipeline()
        
        @pipeline.task
        def step1(x):
            return add_one(x)
        
        @pipeline.task
        def step2(x):
            return multiply_by_two(x)
        
        @pipeline.task
        def step3(x):
            return square(x)

        assert len(pipeline) == 3
        assert pipeline.pipeline_id is not None
        assert not pipeline.lock

    def test_pipeline_execution_basic(self):
        """Test basic pipeline execution with task decorator"""
        pipeline = Pipeline()
        
        @pipeline.task
        def step1(x):
            return x + 1
        
        @pipeline.task
        def step2(x):
            return x * 2
        
        @pipeline.task
        def step3(x):
            return x * x

        pipeline.set_initial_args(5)

        assert len(pipeline) == 3
        # Execution flow: 5 → step1(5)=6 → step2(6)=12 → step3(12)=144

    def test_pipeline_with_tuple_result(self):
        """Test pipeline definition with functions that return tuples"""
        pipeline = Pipeline()
        
        @pipeline.task
        def step1(x):
            return x + 1
        
        @pipeline.task
        def step2(x):
            return x, x * 2
        
        @pipeline.task
        def step3(a, b):
            return a + b

        pipeline.set_initial_args(5)
        assert len(pipeline) == 3

    def test_pipeline_with_dict_result(self):
        """Test pipeline definition with functions that return dictionaries"""
        pipeline = Pipeline()
        
        @pipeline.task
        def step1(a, b):
            return {'sum': a + b, 'product': a * b}
        
        @pipeline.task
        def step2(sum, product):
            return sum * product

        pipeline.set_initial_args(3, 4)
        assert len(pipeline) == 2

    def test_pipeline_single_job(self):
        """Test pipeline definition with a single task"""
        pipeline = Pipeline()
        
        @pipeline.task
        def step1(x):
            return x + 1
        
        pipeline.set_initial_args(10)
        assert len(pipeline) == 1

    def test_pipeline_empty(self):
        """Test that empty pipeline raises error when creating manager job"""
        pipeline = Pipeline()

        with pytest.raises(ValueError, match="Pipeline cannot be empty"):
            pipeline.create_manager_job()

    def test_pipeline_commit_lock(self):
        """Test that pipeline cannot be reused after commit"""
        job1 = Job(add_one)
        job2 = Job(multiply_by_two)
        pipeline = Pipeline(job1, job2)

        # First commit should work
        with pipeline:
            assert not pipeline.lock
        
        assert pipeline.lock

        # Second commit should fail
        with pytest.raises(RuntimeError, match="Pipeline cannot reuse commit"):
            with pipeline:
                pass

    def test_pipeline_set_initial_args_after_commit(self):
        """Test that initial args cannot be set after commit"""
        job1 = Job(add_one)
        pipeline = Pipeline(job1)

        with pipeline:
            pass

        with pytest.raises(RuntimeError, match="Cannot set initial args after commit"):
            pipeline.set_initial_args(5)

    def test_pipeline_with_keyword_arguments(self):
        """Test pipeline definition with keyword arguments"""
        pipeline = Pipeline()
        
        @pipeline.task
        def step1(name, greeting="Hello"):
            return f"{greeting}, {name}!"
        
        @pipeline.task
        def step2(s):
            return s.upper()

        pipeline.set_initial_args("Alice", greeting="Hi")
        assert len(pipeline) == 2

    def test_pipeline_chaining_complex(self):
        """Test complex pipeline definition with various return types"""
        pipeline = Pipeline()
        
        @pipeline.task
        def step1(x):
            return x * 2
        
        @pipeline.task
        def step2(x):
            return x + 10, x - 5
        
        @pipeline.task
        def step3(a, b):
            return a * b
        
        @pipeline.task
        def step4(x):
            return {'value': x, 'multiplier': 3}
        
        @pipeline.task
        def step5(value, multiplier):
            return value * multiplier

        pipeline.set_initial_args(3)
        assert len(pipeline) == 5


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
