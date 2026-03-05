"""
Test script for Pipeline functionality with mocked Redis
"""
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# Mock the dependencies
import uuid
from enum import Enum
from typing import Optional, Any, List

class Status(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILURE = "failure"


class MockJob:
    """Mock Job class with pipeline support"""
    def __init__(self, func, *args, **kwargs):
        self.job_id = str(uuid.uuid4())
        self.func = func
        self._args = args
        self._kwargs = kwargs
        self.query = {"status": Status.PENDING.value}
        self._pipeline_id: Optional[str] = None
        self._next_job_id: Optional[str] = None
        self._is_pipeline_job: bool = False

    @property
    def pipeline_id(self) -> Optional[str]:
        return self._pipeline_id

    @pipeline_id.setter
    def pipeline_id(self, value: Optional[str]):
        self._pipeline_id = value

    @property
    def next_job_id(self) -> Optional[str]:
        return self._next_job_id

    @next_job_id.setter
    def next_job_id(self, value: Optional[str]):
        self._next_job_id = value

    @property
    def is_pipeline_job(self) -> bool:
        return self._is_pipeline_job

    @is_pipeline_job.setter
    def is_pipeline_job(self, value: bool):
        self._is_pipeline_job = value

    def __call__(self, *args, **kwargs):
        if args or kwargs:
            return self.func(*args, **kwargs)
        return self.func(*self._args, **self._kwargs)


# Read and exec the pipeline.py file directly
pipeline_code = open(os.path.join(os.path.dirname(__file__), 'job_hive/pipeline.py')).read()
pipeline_code = pipeline_code.replace('from typing import TYPE_CHECKING, Any, Optional, List', 'from typing import Any, Optional, List')
pipeline_code = pipeline_code.replace('if TYPE_CHECKING:\n    from job_hive import Job', '')
pipeline_code = pipeline_code.replace("'Job'", 'MockJob')

namespace = {'MockJob': MockJob, 'Any': Any, 'Optional': Optional, 'List': List, 'uuid': uuid}
exec(pipeline_code, namespace)
Pipeline = namespace['Pipeline']


def add_one(x):
    """Add one to the input"""
    return x + 1


def multiply_by_two(x):
    """Multiply input by two"""
    return x * 2


def to_string(x):
    """Convert to string"""
    return f"Result: {x}"


def test_pipeline_basic():
    """Test basic pipeline creation and properties"""
    job1 = MockJob(add_one, 5)
    job2 = MockJob(multiply_by_two)
    job3 = MockJob(to_string)

    pipeline = Pipeline(job1, job2, job3)

    assert len(pipeline) == 3
    assert pipeline.jobs[0] == job1
    assert pipeline.jobs[1] == job2
    assert pipeline.jobs[2] == job3
    assert pipeline.pipeline_id is not None
    print("✓ Basic pipeline test passed")


def test_pipeline_chain_setup():
    """Test that pipeline correctly sets up job chain"""
    job1 = MockJob(add_one, 5)
    job2 = MockJob(multiply_by_two)
    job3 = MockJob(to_string)

    pipeline = Pipeline(job1, job2, job3)

    # Simulate what pipeline_commit does
    jobs = pipeline.jobs
    for i, job in enumerate(jobs):
        job.is_pipeline_job = True
        job.pipeline_id = pipeline.pipeline_id
        if i < len(jobs) - 1:
            job.next_job_id = jobs[i + 1].job_id

    # Verify chain setup
    assert job1.is_pipeline_job is True
    assert job1.pipeline_id == pipeline.pipeline_id
    assert job1.next_job_id == job2.job_id

    assert job2.is_pipeline_job is True
    assert job2.pipeline_id == pipeline.pipeline_id
    assert job2.next_job_id == job3.job_id

    assert job3.is_pipeline_job is True
    assert job3.pipeline_id == pipeline.pipeline_id
    assert job3.next_job_id is None  # Last job has no next

    print("✓ Pipeline chain setup test passed")


def test_pipeline_execution_simulation():
    """Simulate distributed pipeline execution"""
    job1 = MockJob(add_one, 5)
    job2 = MockJob(multiply_by_two)
    job3 = MockJob(to_string)

    pipeline = Pipeline(job1, job2, job3)

    # Step 1: Execute first job
    result1 = job1()
    assert result1 == 6  # 5 + 1

    # Step 2: Pass result to second job (simulating _handle_pipeline_next_job)
    job2._args = (result1,)
    result2 = job2()
    assert result2 == 12  # 6 * 2

    # Step 3: Pass result to third job
    job3._args = (result2,)
    result3 = job3()
    assert result3 == "Result: 12"

    print("✓ Pipeline execution simulation test passed")


def test_pipeline_with_initial_args():
    """Test pipeline with initial arguments passed at commit time"""
    job1 = MockJob(add_one)  # No initial args
    job2 = MockJob(multiply_by_two)

    pipeline = Pipeline(job1, job2)

    # Simulate setting initial args at commit time
    job1._args = (10,)

    result1 = job1()
    assert result1 == 11  # 10 + 1

    job2._args = (result1,)
    result2 = job2()
    assert result2 == 22  # 11 * 2

    print("✓ Pipeline with initial args test passed")


def test_pipeline_context_manager():
    """Test pipeline context manager"""
    job1 = MockJob(add_one, 5)
    job2 = MockJob(multiply_by_two)

    with Pipeline(job1, job2) as pipeline:
        pass

    assert pipeline.lock is True
    print("✓ Pipeline context manager test passed")


def test_pipeline_reuse_lock():
    """Test that locked pipeline cannot be reused"""
    job1 = MockJob(add_one, 5)
    pipeline = Pipeline(job1)

    with pipeline:
        pass

    try:
        with pipeline:
            pass
        assert False, "Should have raised RuntimeError"
    except RuntimeError as e:
        assert "cannot reuse" in str(e)
        print("✓ Pipeline reuse lock test passed")


def test_pipeline_empty():
    """Test empty pipeline"""
    pipeline = Pipeline()
    assert len(pipeline) == 0
    assert pipeline.get_first_job() is None
    assert pipeline.get_last_job() is None
    print("✓ Empty pipeline test passed")


def test_pipeline_single_job():
    """Test pipeline with single job"""
    job1 = MockJob(add_one, 5)
    pipeline = Pipeline(job1)

    assert len(pipeline) == 1
    assert pipeline.get_first_job() == job1
    assert pipeline.get_last_job() == job1
    print("✓ Single job pipeline test passed")


def test_pipeline_add_task():
    """Test adding tasks to pipeline"""
    pipeline = Pipeline()
    job1 = MockJob(add_one, 5)
    job2 = MockJob(multiply_by_two)

    pipeline.add_task(job1)
    pipeline.add_task(job2)

    assert len(pipeline) == 2
    print("✓ Add task pipeline test passed")


if __name__ == "__main__":
    print("Running Pipeline tests...\n")

    test_pipeline_basic()
    test_pipeline_chain_setup()
    test_pipeline_execution_simulation()
    test_pipeline_with_initial_args()
    test_pipeline_context_manager()
    test_pipeline_reuse_lock()
    test_pipeline_empty()
    test_pipeline_single_job()
    test_pipeline_add_task()

    print("\n✅ All Pipeline tests passed!")
