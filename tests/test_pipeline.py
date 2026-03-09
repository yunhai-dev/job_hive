import pytest
from job_hive import Pipeline, Job


def sample_task(x):
    return x * 2


def sample_task_with_add(x, y):
    return x + y


class TestPipeline:
    def test_pipeline_initialization(self):
        """Test Pipeline can be initialized with jobs"""
        job1 = Job(sample_task, 5)
        job2 = Job(sample_task, 10)
        pipeline = Pipeline(job1, job2)

        assert len(pipeline) == 2
        assert pipeline.jobs == [job1, job2]
        assert pipeline.lock is False

    def test_pipeline_empty_initialization(self):
        """Test Pipeline can be initialized without jobs"""
        pipeline = Pipeline()
        assert len(pipeline) == 0
        assert pipeline.jobs == []

    def test_pipeline_add_task(self):
        """Test adding tasks to pipeline"""
        pipeline = Pipeline()
        job1 = Job(sample_task, 5)
        job2 = Job(sample_task, 10)

        pipeline.add_task(job1)
        assert len(pipeline) == 1

        pipeline.add_task(job2)
        assert len(pipeline) == 2
        assert pipeline.jobs == [job1, job2]

    def test_pipeline_context_manager(self):
        """Test Pipeline context manager locks the pipeline"""
        job1 = Job(sample_task, 5)
        pipeline = Pipeline(job1)

        assert pipeline.lock is False

        with pipeline:
            pass

        assert pipeline.lock is True

    def test_pipeline_cannot_reuse_commit(self):
        """Test Pipeline cannot be reused after commit"""
        job1 = Job(sample_task, 5)
        pipeline = Pipeline(job1)

        with pipeline:
            pass

        with pytest.raises(RuntimeError, match="Pipeline cannot reuse commit"):
            with pipeline:
                pass

    def test_pipeline_commit_failure(self):
        """Test Pipeline raises error on commit failure"""
        job1 = Job(sample_task, 5)
        pipeline = Pipeline(job1)

        with pytest.raises(RuntimeError, match="Pipeline commit failed"):
            with pipeline:
                raise ValueError("Test error")

    def test_pipeline_repr(self):
        """Test Pipeline string representation"""
        job1 = Job(sample_task, 5)
        job2 = Job(sample_task, 10)
        pipeline = Pipeline(job1, job2)

        repr_str = repr(pipeline)
        assert "Pipeline" in repr_str
        assert "jobs" in repr_str

    def test_pipeline_results_property(self):
        """Test Pipeline results property"""
        pipeline = Pipeline()
        assert pipeline.results == []

        # Results can be set internally
        pipeline._results = [1, 2, 3]
        assert pipeline.results == [1, 2, 3]
