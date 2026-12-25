import re
import unicodedata

def remove_vietnamese_diacritics(text: str) -> str:
    """
    Chuyển đổi chuỗi tiếng Việt có dấu thành không dấu VIẾT HOA và xóa khoảng trắng thừa.
    Ví dụ: '  Nguyễn   Văn   An ' -> 'NGUYEN VAN AN'
    Khớp 100% với cột ho_ten_unsigned trong bảng c360.thong_tin_ca_nhan.
    """
    if not text:
        return ""
    
    # 1. Chuẩn hóa Unicode NFC -> NFD để tách các dấu
    text = unicodedata.normalize('NFD', text)
    
    # 2. Thay thế ký tự đ, Đ thủ công (NFD không tách dấu gạch ngang của đ)
    text = text.replace('đ', 'd').replace('Đ', 'D')
    
    # 3. Loại bỏ các dấu kết hợp (combining diacritical marks)
    text = ''.join(c for c in text if unicodedata.category(c) != 'Mn')
    
    # 4. Viết hoa và chuẩn hóa khoảng trắng
    text = text.upper()
    text = re.sub(r'\s+', ' ', text).strip()
    
    return text

