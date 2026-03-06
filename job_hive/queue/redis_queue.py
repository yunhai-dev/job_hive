import pickle
from typing import Optional

from job_hive.queue.base import BaseQueue
from job_hive.core import Status
from job_hive.utils import as_string, get_now
from job_hive.job import Job

try:
    import redis
except ImportError:
    raise ImportError('RedisQueue requires redis-py to be installed.')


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
        job_ids = self.conn.lpop(self._queue_name, 0)
        if job_ids:
            for job_id in job_ids:
                self.conn.hdel(
                    name=f"hive:job:{job_id}"
                )

    def dequeue(self) -> Optional['Job']:
        job_id = self.conn.lpop(self._queue_name)
        if not job_id:
            return None
        job_id = as_string(job_id)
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

    @property
    def size(self) -> int:
        return self.conn.llen(self._queue_name)

    def ttl(self, job_id: str, ttl: int):
        self.conn.expire(name=f"hive:job:{job_id}", time=ttl)

    def is_empty(self) -> bool:
        return bool(self.conn.llen(self._queue_name))

    def save_pipeline(self, pipeline: 'Pipeline'):
        """
        保存 pipeline 信息到 Redis
        """
        pipeline_key = f"hive:pipeline:{pipeline.pipeline_id}"
        data = pipeline.dumps()
        # Convert all values to bytes for Redis storage
        encoded_data = {}
        for key, value in data.items():
            if isinstance(value, bytes):
                encoded_data[key] = value
            elif isinstance(value, list):
                encoded_data[key] = pickle.dumps(value)
            elif isinstance(value, bool):
                encoded_data[key] = b'True' if value else b'False'
            elif isinstance(value, int):
                encoded_data[key] = str(value).encode()
            else:
                encoded_data[key] = str(value).encode() if value is not None else b''
        self.conn.hset(pipeline_key, mapping=encoded_data)

    def get_pipeline(self, pipeline_id: str) -> Optional[dict]:
        """
        获取 pipeline 信息
        """
        pipeline_key = f"hive:pipeline:{pipeline_id}"
        data = self.conn.hgetall(pipeline_key)
        if not data:
            return None
        
        result = {}
        for key, value in data.items():
            key = as_string(key)
            # Ensure value is bytes for pickle.loads
            if isinstance(value, str):
                value = value.encode()
            
            if key in {'jobs'}:
                # jobs is stored as a list of job_ids
                try:
                    result[key] = pickle.loads(value) if value else []
                except (pickle.UnpicklingError, TypeError):
                    # Fallback: try to parse as string representation of list
                    try:
                        import ast
                        result[key] = ast.literal_eval(as_string(value))
                    except:
                        result[key] = []
            elif key in {'initial_input', 'result'}:
                result[key] = value  # Keep as bytes for pickle.loads later
            elif key in {'current_index'}:
                result[key] = int(as_string(value)) if value else 0
            elif key in {'locked'}:
                result[key] = value == b'True' or value == True if value else False
            else:
                result[key] = as_string(value) if value else None
        return result

    def update_pipeline(self, pipeline_id: str, pipeline_data: dict):
        """
        更新 pipeline 信息
        """
        pipeline_key = f"hive:pipeline:{pipeline_id}"
        # Convert data for Redis storage
        data = {}
        for key, value in pipeline_data.items():
            if isinstance(value, bytes):
                data[key] = value
            elif isinstance(value, list):
                data[key] = pickle.dumps(value)
            elif isinstance(value, bool):
                data[key] = b'True' if value else b'False'
            elif isinstance(value, int):
                data[key] = str(value).encode()
            else:
                data[key] = str(value).encode() if value is not None else b''
        self.conn.hset(pipeline_key, mapping=data)

    def set_job_pipeline_mapping(self, job_id: str, pipeline_id: str):
        """
        设置 job 到 pipeline 的映射
        """
        mapping_key = f"hive:job_pipeline_mapping"
        self.conn.hset(mapping_key, job_id, pipeline_id)

    def get_pipeline_id_for_job(self, job_id: str) -> Optional[str]:
        """
        获取 job 所属的 pipeline ID
        """
        mapping_key = f"hive:job_pipeline_mapping"
        pipeline_id = self.conn.hget(mapping_key, job_id)
        if pipeline_id:
            return as_string(pipeline_id)
        return None

    def __repr__(self):
        return f"RedisQueue(name={self._queue_name})"
