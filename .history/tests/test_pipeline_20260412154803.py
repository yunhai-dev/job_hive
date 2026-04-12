"""
Pipeline功能测试模块
测试需求:
1. 通过创建一个pipeline类将多个task当作初始化参数传递,task将按照传递顺序依次执行
2. 上一个task任务的返回结果作为下一个task任务的入参数
3. 为work添加对应的方法来处理pipeline,参考group的实现逻辑
4. 每个pipeline的入参为第一个task的入参,返回值为最后一个task的返回值
5. 参考group的实现逻辑,尽可能把pipeline处理逻辑封装到pipeline类中
"""
import unittest
import time
import threading
import sys
from pathlib import Path

# 添加父目录到路径
sys.path.insert(0, str(Path(__file__).parent.parent))

from job_hive.queue import RedisQueue
from job_hive import HiveWork, Job, Pipeline


# 使用内存模式或本地Redis进行测试
# 注意: 这些测试需要Redis服务器运行
TEST_REDIS_HOST = 'localhost'
TEST_REDIS_PORT = 6379
TEST_REDIS_PASSWORD = None


class TestPipelineBasic(unittest.TestCase):
    """测试Pipeline类的基本功能"""

    def test_pipeline_init(self):
        """测试Pipeline初始化"""
        # 创建模拟的Job对象
        job1 = Job('tests.test_pipeline.mock_task1')
        job2 = Job('tests.test_pipeline.mock_task2')
        job3 = Job('tests.test_pipeline.mock_task3')

        # 创建Pipeline
        pipeline = Pipeline(job1, job2, job3)

        # 验证初始化
        self.assertEqual(len(pipeline), 3)
        self.assertEqual(pipeline.first_job, job1)
        self.assertEqual(pipeline.last_job, job3)
        self.assertFalse(pipeline.lock)
        self.assertIsNotNone(pipeline.pipeline_id)

    def test_pipeline_add_task(self):
        """测试Pipeline添加任务"""
        job1 = Job('tests.test_pipeline.mock_task1')
        job2 = Job('tests.test_pipeline.mock_task2')

        pipeline = Pipeline(job1)
        self.assertEqual(len(pipeline), 1)

        pipeline.add_task(job2)
        self.assertEqual(len(pipeline), 2)
        self.assertEqual(pipeline.last_job, job2)

    def test_pipeline_context_manager(self):
        """测试Pipeline上下文管理器"""
        job1 = Job('tests.test_pipeline.mock_task1')
        pipeline = Pipeline(job1)

        with pipeline:
            self.assertFalse(pipeline.lock)

        # 退出上下文后应该被锁定
        self.assertTrue(pipeline.lock)

        # 再次使用应该抛出异常
        with self.assertRaises(RuntimeError):
            with pipeline:
                pass

    def test_pipeline_set_initial_args(self):
        """测试Pipeline设置初始参数"""
        job1 = Job('tests.test_pipeline.mock_task1')
        pipeline = Pipeline(job1)

        pipeline.set_initial_args(10, 20, key='value')

        args, kwargs = pipeline.get_job_input(0)
        self.assertEqual(args, (10, 20))
        self.assertEqual(kwargs, {'key': 'value'})

    def test_pipeline_get_job_input(self):
        """测试Pipeline获取任务输入"""
        job1 = Job('tests.test_pipeline.mock_task1')
        job2 = Job('tests.test_pipeline.mock_task2')
        pipeline = Pipeline(job1, job2)

        # 设置初始参数
        pipeline.set_initial_args(100)

        # 第一个任务的输入
        args1, kwargs1 = pipeline.get_job_input(0)
        self.assertEqual(args1, (100,))
        self.assertEqual(kwargs1, {})

        # 后续任务的输入（使用前一个任务的结果）
        args2, kwargs2 = pipeline.get_job_input(1, previous_result=200)
        self.assertEqual(args2, (200,))
        self.assertEqual(kwargs2, {})

    def test_pipeline_job_index(self):
        """测试Pipeline任务索引相关方法"""
        job1 = Job('tests.test_pipeline.mock_task1')
        job2 = Job('tests.test_pipeline.mock_task2')
        job3 = Job('tests.test_pipeline.mock_task3')

        pipeline = Pipeline(job1, job2, job3)

        # 测试get_job_index
        self.assertEqual(pipeline.get_job_index(job1.job_id), 0)
        self.assertEqual(pipeline.get_job_index(job2.job_id), 1)
        self.assertEqual(pipeline.get_job_index(job3.job_id), 2)
        self.assertEqual(pipeline.get_job_index('nonexistent'), -1)

        # 测试is_first_job
        self.assertTrue(pipeline.is_first_job(job1.job_id))
        self.assertFalse(pipeline.is_first_job(job2.job_id))

        # 测试is_last_job
        self.assertTrue(pipeline.is_last_job(job3.job_id))
        self.assertFalse(pipeline.is_last_job(job2.job_id))

        # 测试get_next_job
        self.assertEqual(pipeline.get_next_job(job1.job_id), job2)
        self.assertEqual(pipeline.get_next_job(job2.job_id), job3)
        self.assertIsNone(pipeline.get_next_job(job3.job_id))

    def test_pipeline_serialization(self):
        """测试Pipeline序列化和反序列化"""
        job1 = Job('tests.test_pipeline.mock_task1')
        job2 = Job('tests.test_pipeline.mock_task2')

        pipeline = Pipeline(job1, job2)
        pipeline.set_initial_args(10, 20, key='value')

        # 序列化
        data = pipeline.to_dict()
        self.assertEqual(data['pipeline_id'], pipeline.pipeline_id)
        self.assertEqual(data['job_ids'], [job1.job_id, job2.job_id])
        self.assertTrue('initial_args' in data)
        self.assertTrue('initial_kwargs' in data)

        # 反序列化
        restored_pipeline = Pipeline.from_dict(data, [job1, job2])
        self.assertEqual(restored_pipeline.pipeline_id, pipeline.pipeline_id)
        self.assertEqual(len(restored_pipeline), 2)


class TestPipelineIntegration(unittest.TestCase):
    """测试Pipeline与Worker的集成"""

    def setUp(self):
        """测试前准备"""
        try:
            self.queue = RedisQueue(
                name="test_pipeline",
                host=TEST_REDIS_HOST,
                port=TEST_REDIS_PORT,
                password=TEST_REDIS_PASSWORD
            )
            # 清空测试队列
            self.queue.clear()
            self.work = HiveWork(queue=self.queue)
        except Exception as e:
            self.skipTest(f"Redis连接失败: {e}")

    def tearDown(self):
        """测试后清理"""
        try:
            self.queue.clear()
            self.queue.close()
        except:
            pass

    def test_pipeline_commit(self):
        """测试pipeline_commit方法"""
        @self.work.delay_task()
        def task1(x):
            return x + 1

        @self.work.delay_task()
        def task2(x):
            return x * 2

        # 创建Pipeline
        pipeline = Pipeline(task1(), task2())

        # 提交pipeline
        result = self.work.pipeline_commit(pipeline, 5)

        # 验证返回的是pipeline对象
        self.assertIsInstance(result, Pipeline)
        self.assertEqual(result.pipeline_id, pipeline.pipeline_id)

        # 验证pipeline已被锁定
        self.assertTrue(pipeline.lock)

    def test_pipeline_single_task(self):
        """测试单个任务的Pipeline"""
        results = []

        @self.work.delay_task()
        def single_task(x):
            results.append(x)
            return x * 2

        pipeline = Pipeline(single_task())
        self.work.pipeline_commit(pipeline, 10)

        # 验证任务已入队
        self.assertEqual(len(self.queue), 1)

    def test_pipeline_empty(self):
        """测试空Pipeline"""
        pipeline = Pipeline()

        # 空pipeline应该可以创建
        self.assertEqual(len(pipeline), 0)
        self.assertIsNone(pipeline.first_job)
        self.assertIsNone(pipeline.last_job)


# 模拟任务函数，用于测试
def mock_task1(x):
    return x + 1


def mock_task2(x):
    return x * 2


def mock_task3(x):
    return f"result: {x}"


class TestPipelineExecution(unittest.TestCase):
    """
    测试Pipeline任务执行流程
    注意: 这些测试需要运行Worker来处理任务
    """

    def setUp(self):
        """测试前准备"""
        try:
            self.queue = RedisQueue(
                name="test_pipeline_exec",
                host=TEST_REDIS_HOST,
                port=TEST_REDIS_PORT,
                password=TEST_REDIS_PASSWORD
            )
            self.queue.clear()
            self.work = HiveWork(queue=self.queue)
        except Exception as e:
            self.skipTest(f"Redis连接失败: {e}")

    def tearDown(self):
        """测试后清理"""
        try:
            self.queue.clear()
            self.queue.close()
        except:
            pass

    def test_pipeline_result_storage(self):
        """测试Pipeline结果存储到Redis"""
        @self.work.delay_task()
        def task1(x):
            return x + 10

        @self.work.delay_task()
        def task2(x):
            return x * 2

        pipeline = Pipeline(task1(), task2())
        self.work.pipeline_commit(pipeline, 5)

        # 验证pipeline信息已保存到Redis
        pipeline_data = self.queue.get_pipeline(pipeline.pipeline_id)
        self.assertIsNotNone(pipeline_data)
        self.assertEqual(pipeline_data['pipeline_id'], pipeline.pipeline_id)
        self.assertEqual(len(pipeline_data['job_ids']), 2)

    def test_pipeline_job_pipeline_id(self):
        """测试任务与Pipeline的关联"""
        @self.work.delay_task()
        def task1(x):
            return x + 1

        @self.work.delay_task()
        def task2(x):
            return x * 2

        job1 = task1()
        job2 = task2()

        pipeline = Pipeline(job1, job2)
        self.work.pipeline_commit(pipeline, 5)

        # 验证任务已关联到pipeline
        pipeline_id1 = self.queue.get_job_pipeline_id(job1.job_id)
        pipeline_id2 = self.queue.get_job_pipeline_id(job2.job_id)

        self.assertEqual(pipeline_id1, pipeline.pipeline_id)
        self.assertEqual(pipeline_id2, pipeline.pipeline_id)


class TestPipelineComparisonWithGroup(unittest.TestCase):
    """对比测试Pipeline和Group的实现一致性"""

    def test_similar_interface(self):
        """测试Pipeline和Group具有相似的接口"""
        from job_hive import Group

        job1 = Job('tests.test_pipeline.mock_task1')
        job2 = Job('tests.test_pipeline.mock_task2')

        pipeline = Pipeline(job1, job2)
        group = Group(job1, job2)

        # 两者都应该支持len()
        self.assertEqual(len(pipeline), len(group))

        # 两者都应该支持jobs属性
        self.assertEqual(len(pipeline.jobs), len(group.jobs))

        # 两者都应该支持上下文管理器
        with pipeline:
            pass

        with group:
            pass

        # 两者都应该被锁定
        self.assertTrue(pipeline.lock)
        self.assertTrue(group.lock)

    def test_add_task_consistency(self):
        """测试add_task方法的一致性"""
        from job_hive import Group

        job1 = Job('tests.test_pipeline.mock_task1')
        job2 = Job('tests.test_pipeline.mock_task2')

        pipeline = Pipeline(job1)
        group = Group(job1)

        pipeline.add_task(job2)
        group.add_task(job2)

        self.assertEqual(len(pipeline), len(group))


if __name__ == '__main__':
    # 运行测试
    unittest.main(verbosity=2)
