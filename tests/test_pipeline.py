import pytest
from job_hive import Job, Pipeline


# 定义测试函数
def add_one(x):
    return x + 1

def multiply_by_two(x):
    return x * 2

def subtract_three(x):
    return x - 3


class TestPipeline:
    """测试 Pipeline 类的功能"""

    def test_pipeline_creation(self):
        """测试 Pipeline 的创建和添加任务功能"""
        # 创建任务
        job1 = Job(add_one, 5)
        job2 = Job(multiply_by_two)
        job3 = Job(subtract_three)
        
        # 创建 pipeline
        pipeline = Pipeline(job1, job2, job3)
        
        # 验证 pipeline 中的任务数量
        assert len(pipeline) == 3
        assert len(pipeline.jobs) == 3
        
        # 添加任务
        job4 = Job(add_one)
        pipeline.add_task(job4)
        assert len(pipeline) == 4

    def test_pipeline_context_manager(self):
        """测试 Pipeline 的上下文管理器功能"""
        # 创建任务
        job1 = Job(add_one, 5)
        job2 = Job(multiply_by_two)
        
        # 创建 pipeline
        pipeline = Pipeline(job1, job2)
        
        # 验证初始状态
        assert not pipeline.lock
        
        # 使用上下文管理器
        with pipeline:
            pass
        
        # 验证锁定状态
        assert pipeline.lock
        
        # 验证重复使用会抛出异常
        with pytest.raises(RuntimeError):
            with pipeline:
                pass

    def test_pipeline_repr(self):
        """测试 Pipeline 的字符串表示"""
        # 创建任务
        job1 = Job(add_one, 5)
        
        # 创建 pipeline
        pipeline = Pipeline(job1)
        
        # 验证字符串表示
        repr_str = repr(pipeline)
        assert "Pipeline" in repr_str
        assert "jobs" in repr_str