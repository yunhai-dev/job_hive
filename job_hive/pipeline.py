from typing import TYPE_CHECKING, List, Any, Optional
import json
import pickle
import uuid

if TYPE_CHECKING:
    from job_hive import Job
    from job_hive.queue import RedisQueue


class Pipeline:
    """
    Represents a pipeline of jobs that execute sequentially.
    The output of each job is passed as input to the next job.
    """

    def __init__(self, *args: 'Job') -> None:
        self._jobs: List['Job'] = list(args)
        self._locked = False
        self._pipeline_id: str = str(uuid.uuid4())
        self._queue: Optional['RedisQueue'] = None

    def add_task(self, delay_job: 'Job'):
        """
        Adds a job to the pipeline.
        """
        if self._locked:
            raise RuntimeError("Pipeline cannot be modified after commit")
        self._jobs.append(delay_job)

    @property
    def jobs(self):
        return self._jobs

    @property
    def lock(self):
        return self._locked

    @property
    def pipeline_id(self):
        return self._pipeline_id

    @pipeline_id.setter
    def pipeline_id(self, value: str):
        self._pipeline_id = value

    @property
    def queue(self):
        return self._queue

    @queue.setter
    def queue(self, value: 'RedisQueue'):
        self._queue = value

    def _store_pipeline_state(self, state: dict):
        """存储pipeline状态到Redis"""
        if self._queue:
            key = f"hive:pipeline:{self._pipeline_id}"
            self._queue.conn.hset(key, mapping={
                'state': pickle.dumps(state),
                'status': 'running'
            })

    def _get_pipeline_state(self) -> Optional[dict]:
        """从Redis获取pipeline状态"""
        if self._queue:
            key = f"hive:pipeline:{self._pipeline_id}"
            data = self._queue.conn.hgetall(key)
            if data:
                return pickle.loads(data.get(b'state', b'{}'))
        return None

    def _update_job_with_result(self, job: 'Job', result: Any):
        """更新Job对象的参数，使用前一个任务的结果"""
        if isinstance(result, tuple):
            job._args = result
        elif isinstance(result, dict):
            job._kwargs = result
        else:
            job._args = (result,)
        # 重新生成job_id
        job.job_id = str(uuid.uuid4())

    def __enter__(self):
        if self._locked:
            raise RuntimeError("Pipeline cannot reuse commit")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            raise RuntimeError("Pipeline commit failed") from exc_val
        self._locked = True

    def __len__(self):
        return len(self._jobs)

    def __repr__(self):
        return f"Pipeline(id={self._pipeline_id}, jobs={self._jobs})"
