"""
Pipeline 数据存储管理模块

提供独立的 Pipeline 数据存储和管理功能，与 Job 队列分离
"""
import pickle
from typing import TYPE_CHECKING, Optional, Dict, Any

from job_hive.core import Status
from job_hive.utils import as_string

try:
    import redis
except ImportError:
    raise ImportError('PipelineStore requires redis-py to be installed.')

if TYPE_CHECKING:
    from job_hive.pipeline import Pipeline
    from job_hive.queue import RedisQueue


class PipelineStore:
    """
    独立的 Pipeline 数据存储管理类
    
    职责：
    1. Pipeline 元数据的存储和读取
    2. Job 到 Pipeline 的映射管理
    3. Pipeline 状态管理
    
    注意：此类不管理 Job 队列，只管理 Pipeline 的协调数据
    
    连接池管理：
    - 可以通过传入 RedisQueue 实例来共享连接池
    - 也可以独立配置连接参数
    """
    
    def __init__(
        self,
        queue: Optional['RedisQueue'] = None,
        host: str = "localhost",
        port: int = 6379,
        db: int = 0,
        password: str = None,
    ):
        """
        初始化 PipelineStore
        
        :param queue: RedisQueue 实例，如果提供则共享其连接池
        :param host: Redis 主机（独立配置时使用）
        :param port: Redis 端口（独立配置时使用）
        :param db: Redis 数据库（独立配置时使用）
        :param password: Redis 密码（独立配置时使用）
        """
        if queue is not None:
            # 共享 RedisQueue 的连接池
            self._pool = queue._pool
        else:
            # 独立创建连接池
            self._pool: redis.ConnectionPool = redis.ConnectionPool(
                host=host,
                port=port,
                db=db,
                password=password,
            )
    
    @property
    def conn(self):
        """获取 Redis 连接"""
        return redis.Redis(connection_pool=self._pool)
    
    def _get_pipeline_key(self, pipeline_id: str) -> str:
        """获取 Pipeline 存储的 Redis Key"""
        return f"hive:pipeline:{pipeline_id}"
    
    def _get_mapping_key(self) -> str:
        """获取 Job-Pipeline 映射的 Redis Key"""
        return "hive:job_pipeline_mapping"
    
    def save(self, pipeline: 'Pipeline'):
        """
        保存 Pipeline 信息到存储
        
        :param pipeline: Pipeline 对象
        """
        pipeline_key = self._get_pipeline_key(pipeline.pipeline_id)
        data = pipeline.dumps()
        
        # 将所有值转换为 bytes 以便 Redis 存储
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
    
    def get(self, pipeline_id: str) -> Optional[Dict[str, Any]]:
        """
        获取 Pipeline 信息
        
        :param pipeline_id: Pipeline ID
        :return: Pipeline 数据字典
        """
        pipeline_key = self._get_pipeline_key(pipeline_id)
        data = self.conn.hgetall(pipeline_key)
        if not data:
            return None
        
        result = {}
        for key, value in data.items():
            key = as_string(key)
            # 确保 value 是 bytes
            if isinstance(value, str):
                value = value.encode()
            
            if key == 'jobs':
                # jobs 存储为 job_id 列表
                try:
                    result[key] = pickle.loads(value) if value else []
                except (pickle.UnpicklingError, TypeError):
                    result[key] = []
            elif key in {'initial_input', 'result'}:
                # 保持为 bytes，供后续 pickle.loads 使用
                result[key] = value
            elif key == 'current_index':
                result[key] = int(as_string(value)) if value else 0
            elif key == 'locked':
                result[key] = value == b'True' if value else False
            else:
                result[key] = as_string(value) if value else None
        
        return result
    
    def update(self, pipeline_id: str, pipeline_data: Dict[str, Any]):
        """
        更新 Pipeline 信息
        
        :param pipeline_id: Pipeline ID
        :param pipeline_data: Pipeline 数据字典
        """
        pipeline_key = self._get_pipeline_key(pipeline_id)
        
        # 转换数据为 Redis 存储格式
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
    
    def delete(self, pipeline_id: str):
        """
        删除 Pipeline 信息
        
        :param pipeline_id: Pipeline ID
        """
        pipeline_key = self._get_pipeline_key(pipeline_id)
        self.conn.delete(pipeline_key)
    
    def set_job_mapping(self, job_id: str, pipeline_id: str):
        """
        设置 Job 到 Pipeline 的映射
        
        :param job_id: Job ID
        :param pipeline_id: Pipeline ID
        """
        mapping_key = self._get_mapping_key()
        self.conn.hset(mapping_key, job_id, pipeline_id)
    
    def get_pipeline_id_by_job(self, job_id: str) -> Optional[str]:
        """
        根据 Job ID 获取所属的 Pipeline ID
        
        :param job_id: Job ID
        :return: Pipeline ID 或 None
        """
        mapping_key = self._get_mapping_key()
        pipeline_id = self.conn.hget(mapping_key, job_id)
        if pipeline_id:
            return as_string(pipeline_id)
        return None
    
    def remove_job_mapping(self, job_id: str):
        """
        移除 Job 到 Pipeline 的映射
        
        :param job_id: Job ID
        """
        mapping_key = self._get_mapping_key()
        self.conn.hdel(mapping_key, job_id)
    
    def get_pipeline_status(self, pipeline_id: str) -> Optional[Status]:
        """
        获取 Pipeline 状态
        
        :param pipeline_id: Pipeline ID
        :return: Status 枚举值
        """
        pipeline_data = self.get(pipeline_id)
        if pipeline_data:
            status_str = pipeline_data.get("status", Status.PENDING.value)
            return Status(status_str)
        return None
    
    def set_pipeline_status(self, pipeline_id: str, status: Status):
        """
        设置 Pipeline 状态
        
        :param pipeline_id: Pipeline ID
        :param status: Status 枚举值
        """
        pipeline_data = self.get(pipeline_id)
        if pipeline_data:
            pipeline_data["status"] = status.value
            self.update(pipeline_id, pipeline_data)
    
    def close(self):
        """
        关闭存储连接
        
        注意：如果连接池是共享的（从 RedisQueue 传入），
        则不应调用此方法，否则会影响 RedisQueue 的连接
        """
        self._pool.close()
