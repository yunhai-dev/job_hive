import pickle
from typing import Optional, Union

from job_hive.queue.base import BaseQueue
from job_hive.core import Status
from job_hive.utils import as_string, get_now
from job_hive.job import Job

try:
    import redis
except ImportError:
    raise ImportError('RedisQueue requires redis-py to be installed.')

from job_hive.pipeline import PipelineJob


class RedisQueue(BaseQueue):

    def __init__(
            self,
            name: str,
            host: str = "localhost",
            port: int = 6379,
            db: int = 0,
            password: str = None,
    ):
        if name is None:
            raise ValueError('Queue name cannot be None.')
        self._queue_name = f"hive:queue:{name}"
        self._pool: redis.ConnectionPool = redis.ConnectionPool(
            host=host,
            port=port,
            db=db,
            password=password,
        )

    @property
    def conn(self):
        return redis.Redis(connection_pool=self._pool)

    def enqueue(self, *args: 'Job'):
        for job in args:
            job.query['created_at'] = job.created_at
            self.conn.hset(
                name=f"hive:job:{job.job_id}",
                mapping=job.dumps()
            )
        self.conn.rpush(
            self._queue_name,
            *(job.job_id for job in args)
        )

    def enqueue_pipeline(self, pipeline_job: PipelineJob):
        """
        Enqueue a pipeline job to the queue.
        Pipeline jobs are stored with a special prefix and executed sequentially.
        """
        pipeline_job.query['created_at'] = get_now()
        # Store pipeline job with a special key prefix
        self.conn.hset(
            name=f"hive:pipeline:{pipeline_job.job_id}",
            mapping=pipeline_job.dumps()
        )
        # Add to the queue with a special prefix to identify it as a pipeline
        self.conn.rpush(
            self._queue_name,
            f"pipeline:{pipeline_job.job_id}"
        )

    def remove(self, job: 'Job'):
        self.conn.hdel(
            name=f"hive:job:{job.job_id}"
        )
        self.conn.lrem(
            self._queue_name,
            0,
            job.job_id
        )
        job.query.clear()

    def clear(self):
        """Clear all jobs from the queue."""
        # Get all job IDs from the queue
        job_ids = self.conn.lrange(self._queue_name, 0, -1)
        # Delete all job hashes
        for job_id in job_ids:
            job_id = as_string(job_id)
            # Check if it's a pipeline job
            if job_id.startswith("pipeline:"):
                pipeline_id = job_id[9:]
                self.conn.delete(f"hive:pipeline:{pipeline_id}")
            else:
                self.conn.delete(f"hive:job:{job_id}")
        # Clear the queue
        self.conn.ltrim(self._queue_name, 1, 0)

    def dequeue(self) -> Optional[Union['Job', PipelineJob]]:
        item = self.conn.lpop(self._queue_name)
        if not item:
            return None
        item = as_string(item)

        # Check if it's a pipeline job
        if item.startswith("pipeline:"):
            pipeline_id = item[9:]  # Remove "pipeline:" prefix
            self.conn.hset(
                name=f"hive:pipeline:{pipeline_id}",
                mapping={
                    "status": Status.RUNNING.value,
                    "started_at": get_now()
                }
            )
            pipeline_mapping = self.conn.hgetall(name=f"hive:pipeline:{pipeline_id}")
            return self._transform_pipeline_mapping(pipeline_mapping)
        else:
            job_id = item
            self.conn.hset(
                name=f"hive:job:{job_id}",
                mapping={
                    "status": Status.RUNNING.value,
                    "started_at": get_now()
                }
            )
            job_mapping = self.conn.hgetall(name=f"hive:job:{job_id}")
            return Job._loads(self._transform_job_mapping(job_mapping))

    def update_status(self, job: 'Job'):
        self.conn.hset(
            name=f"hive:job:{job.job_id}",
            mapping=job.dumps()
        )

    def close(self):
        self._pool.close()

    def get_job(self, job_id: str) -> Optional['Job']:
        job_mapping = self.conn.hgetall(name=f"hive:job:{job_id}")
        if not job_mapping:
            return None
        return Job._loads(self._transform_job_mapping(job_mapping))

    @staticmethod
    def _transform_job_mapping(job_mapping: dict):
        job_decode_mapping = {}
        for key, value in job_mapping.items():
            key = as_string(key)
            job_decode_mapping[key] = pickle.loads(value) if key in {'args', 'kwargs', 'result',
                                                                     'error'} else as_string(value)
        return job_decode_mapping

    def _transform_pipeline_mapping(self, pipeline_mapping: dict):
        """Transform pipeline mapping from Redis to a PipelineJob object."""
        from job_hive.pipeline import PipelineJob

        pipeline_decode_mapping = {}
        for key, value in pipeline_mapping.items():
            key = as_string(key)
            if key == 'jobs':
                pipeline_decode_mapping[key] = pickle.loads(value)
            elif key in {'result', 'error'}:
                pipeline_decode_mapping[key] = pickle.loads(value)
            else:
                pipeline_decode_mapping[key] = as_string(value)
        return PipelineJob._loads(pipeline_decode_mapping)

    def update_pipeline_status(self, pipeline_job: PipelineJob):
        """Update the status of a pipeline job in Redis."""
        self.conn.hset(
            name=f"hive:pipeline:{pipeline_job.job_id}",
            mapping=pipeline_job.dumps()
        )

    def get_pipeline(self, pipeline_id: str) -> Optional[PipelineJob]:
        """Get a pipeline job by its ID."""
        pipeline_mapping = self.conn.hgetall(name=f"hive:pipeline:{pipeline_id}")
        if not pipeline_mapping:
            return None
        return self._transform_pipeline_mapping(pipeline_mapping)

    def ttl_pipeline(self, pipeline_id: str, ttl: int):
        """Set TTL for a pipeline job."""
        self.conn.expire(name=f"hive:pipeline:{pipeline_id}", time=ttl)

    @property
    def size(self) -> int:
        return self.conn.llen(self._queue_name)

    def ttl(self, job_id: str, ttl: int):
        self.conn.expire(name=f"hive:job:{job_id}", time=ttl)

    def is_empty(self) -> bool:
        return self.conn.llen(self._queue_name) == 0

    def __repr__(self):
        return f"RedisQueue(name={self._queue_name})"
