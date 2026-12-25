import hashlib
import time
from typing import List, Optional
from fastapi import Header, HTTPException, status
from .db import get_db_cursor

# Bộ nhớ đệm API Keys trong RAM (TTL 60s) để giảm tải DB
_API_KEY_CACHE = {}
_CACHE_TTL_SEC = 60

class ClientAuth:
    def __init__(self, key_hash: str, client_name: str, scopes: List[str]):
        self.key_hash = key_hash
        self.client_name = client_name
        self.scopes = scopes

    def has_scope(self, required_scope: str) -> bool:
        return "ALL" in self.scopes or required_scope in self.scopes

def get_current_client(x_api_key: Optional[str] = Header(None, alias="X-API-Key")) -> ClientAuth:
    if not x_api_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Thiếu header xác thực 'X-API-Key'."
        )
    
    # Tính mã băm SHA-256 của key
    key_hash = hashlib.sha256(x_api_key.encode("utf-8")).hexdigest()
    now = time.time()
    
    # Kiểm tra cache
    if key_hash in _API_KEY_CACHE:
        client, exp_time = _API_KEY_CACHE[key_hash]
        if now < exp_time:
            return client
    
    # Tra cứu từ bảng c360.api_keys
    with get_db_cursor() as cur:
        cur.execute("""
            SELECT client_name, scopes, is_active 
            FROM c360.api_keys 
            WHERE key_hash = %s;
        """, (key_hash,))
        row = cur.fetchone()
        
    if not row:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="API Key không hợp lệ hoặc không tồn tại."
        )
        
    if not row["is_active"]:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="API Key đã bị vô hiệu hóa."
        )
        
    client = ClientAuth(key_hash=key_hash, client_name=row["client_name"], scopes=row["scopes"])
    _API_KEY_CACHE[key_hash] = (client, now + _CACHE_TTL_SEC)
    return client

