import os
import polars as pl
from google.cloud import bigquery

# --- CẤU HÌNH ---
# ID Project của bạn (Lấy từ tên file json lúc nãy)
PROJECT_ID = "etl-student-project-485714" 

# Đường dẫn file
KEY_PATH = "key.json"
CSV_PATH = "data/raw/taxi_data.csv"
PARQUET_PATH = "data/processed/taxi_data.parquet"
DATASET_ID = "nyc_taxi_dataset"
TABLE_ID = "yellow_trips"

# Thiết lập chìa khóa xác thực cho Google Cloud
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = KEY_PATH

def run_etl():
    print("🚀 BƯỚC 1: Đọc và xử lý dữ liệu với Polars...")
    
    # 1. EXTRACT & TRANSFORM
    # Dùng scan_csv (Lazy Evaluation) để xử lý file lớn nhanh hơn
    q = (
        pl.scan_csv(CSV_PATH)
        # Transform: Chỉ giữ lại các chuyến đi có hành khách
        .filter(pl.col("passenger_count") > 0)
        # Transform: Ép kiểu dữ liệu chuẩn xác
        .with_columns([
            pl.col("passenger_count").cast(pl.Int64),
            pl.col("total_amount").cast(pl.Float64)
        ])
    )
    
    # Thực thi lệnh và tạo DataFrame
    df = q.collect()
    print(f"✅ Đã xử lý xong. Số dòng sạch: {df.height}")

    print("🚀 BƯỚC 2: Lưu file Parquet (nén dữ liệu)...")
    # Tạo thư mục đích nếu chưa có
    os.makedirs("data/processed", exist_ok=True)
    # Lưu file dạng Parquet (nhẹ hơn và nhanh hơn CSV)
    df.write_parquet(PARQUET_PATH)
    print("✅ Đã tạo file Parquet thành công.")

    print("🚀 BƯỚC 3: Upload lên BigQuery...")
    client = bigquery.Client(project=PROJECT_ID)
    
    # Kiểm tra hoặc tạo Dataset trên Cloud
    dataset_ref = client.dataset(DATASET_ID)
    try:
        client.get_dataset(dataset_ref)
        print(f"🔹 Dataset {DATASET_ID} đã tồn tại.")
    except Exception:
        print(f"🔸 Đang tạo mới dataset {DATASET_ID}...")
        client.create_dataset(DATASET_ID)

    # Cấu hình upload file Parquet
    table_ref = dataset_ref.table(TABLE_ID)
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition="WRITE_TRUNCATE", # Ghi đè nếu bảng đã có dữ liệu cũ
    )

    # Bắt đầu đẩy dữ liệu lên
    with open(PARQUET_PATH, "rb") as source_file:
        job = client.load_table_from_file(source_file, table_ref, job_config=job_config)

    job.result() # Chờ upload hoàn tất
    print(f"🎉 HOÀN THÀNH! Dữ liệu đã lên BigQuery bảng: {TABLE_ID}")

if __name__ == "__main__":
    run_etl()