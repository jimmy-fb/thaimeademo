# HDFC Securities CDC Demo (EN | ไทย)

This guide explains how to demonstrate the complete pipeline: dashboards, Spark export to S3, dbt transformations, and (optional) Airflow loading into Firebolt.

คู่มือนี้อธิบายวิธีสาธิตระบบทั้งหมด: แดชบอร์ด, การส่งออกด้วย Spark ไปยัง S3, การแปลงข้อมูลด้วย dbt และ (ตัวเลือก) โหลดข้อมูลด้วย Airflow ไปยัง Firebolt

---

## 1) Prerequisites | ข้อกำหนดเบื้องต้น
- Docker & Docker Compose
- Python 3.9+
- Fill `.env` with your credentials (ดูตัวอย่างใน `env.example`)
  - FIREBOLT_ACCOUNT, FIREBOLT_ENGINE, FIREBOLT_DATABASE, FIREBOLT_CLIENT_ID, FIREBOLT_CLIENT_SECRET
  - AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_REGION, S3_BUCKET, S3_PREFIX
  - MYSQL_PORT should be 3307 (Docker mapping)

---

## 2) Start core services | เริ่มบริการหลัก
```bash
cd "/Users/jauneetsingh/Downloads/HDFC Securities CDC (MySQL-Debezium-Firebolt)/mysql-debezium-firebolt-public"
docker-compose up -d
```
- Services: Zookeeper, Kafka, Kafka Connect, MySQL (mapped to host 3307)
- รอ 20–40 วินาที เพื่อให้ Kafka Connect พร้อมทำงาน

---

## 3) Dashboards | แดชบอร์ด
### English UI | อังกฤษ
```bash
./launch_dashboard.sh
```
Open http://localhost:8501

### Thai / Bilingual UI | ไทย / สองภาษา
```bash
source streamlit_env/bin/activate
streamlit run hdfc_cdc_dashboard_th.py --server.port=8502 --server.headless=true
```
Open http://localhost:8502

What to show | สิ่งที่สาธิต
- Generate Trades → Inserts into MySQL → CDC via Debezium/Kafka → Firebolt
- Firebolt analytics charts (Top symbols by volume, Volume over time)
- สาธิตการสร้างคำสั่งซื้อขาย → ไหลผ่าน CDC → วิเคราะห์ใน Firebolt

Tips | เคล็ดลับ
- ถ้าเชื่อมต่อ MySQL ผิดพอร์ต (เห็น 3306) ให้ตรวจสอบ `.env` เป็น `MYSQL_PORT=3307` แล้วรีเฟรชหน้า

---

## 4) Spark export to S3 | ส่งออกด้วย Spark ไปยัง S3
### From UI | ผ่านหน้าจอ
- Thai UI: click "Run Spark Export" (จะแสดงรายการไฟล์ใน S3 หลังรันเสร็จ)

### CLI
```bash
chmod +x run_spark_mysql_to_s3.sh
./run_spark_mysql_to_s3.sh
# Verify S3
aws s3 ls s3://$S3_BUCKET/$S3_PREFIX/ --recursive
```
- Output Parquet files will appear under `s3://$S3_BUCKET/$S3_PREFIX/`

---

## 5) dbt transformations | การแปลงข้อมูลด้วย dbt
Models | โมเดล:
- `public.transformed1`: volume by symbol from `public.hdfc_equity_trades`
- `public.transformed2`: client metrics from `public.hdfc_equity_trades`

### From UI | ผ่านหน้าจอ
- Thai UI: click "Run dbt (transformed1 & transformed2)"

### CLI
```bash
bash run_dbt.sh
```
Validate in Firebolt | ตรวจสอบใน Firebolt:
```sql
SELECT COUNT(*) FROM public.transformed1;
SELECT COUNT(*) FROM public.transformed2;
```

---

## 6) Optional: Airflow DAG | ตัวเลือก: Airflow DAG
DAG file:
- `airflow/dags/firebolt_airflowjob_parquet.py`

What it does | ทำอะไร
- Start engine → Create `public` schema → Create EXTERNAL TABLE over Spark Parquet (S3) → Create `public.airflowjob` → Insert → Stop engine

Steps | ขั้นตอน
1) Copy the DAG into your Airflow dags folder | คัดลอก DAG ไปยังโฟลเดอร์ dags ของ Airflow:
```bash
cp airflow/dags/firebolt_airflowjob_parquet.py $AIRFLOW_HOME/dags/
```
2) In Airflow UI, create Connection `firebolt` (type: Firebolt) with your credentials
3) Create Variables: 
   - `firebolt_engine_name` (e.g., `jimmydemo`)
   - `s3_bucket` (e.g., `jauneet-bucket-ibg`)
   - `s3_prefix` (e.g., `meademo/mysql_export/equity_trades/`)
4) Trigger the DAG `firebolt_airflowjob_parquet` and verify:
```sql
SELECT COUNT(*) FROM public.airflowjob;
```
หมายเหตุ: หากใช้ Airflow หลายอินสแตนซ์ ให้ชี้ `$AIRFLOW_HOME` ให้ถูกอินสแตนซ์ และรีสตาร์ท scheduler/webserver

---

## 7) Optional: Expose MySQL via ngrok | ตัวเลือก: เปิด MySQL ผ่าน ngrok
```bash
brew install ngrok
ngrok config add-authtoken <YOUR_TOKEN>
ngrok tcp 3307
# Connect
# mysql -h NGROK_HOST -P NGROK_PORT -u root -pRootPwd!2025 demo_db
```

---

## 8) Troubleshooting | การแก้ปัญหา
- MySQL: ใช้ `127.0.0.1:3307` (Docker mapping)
- Kafka Connect ยังไม่พร้อม: รอ 20–40 วินาทีหลัง `docker-compose up`
- Firebolt: ตรวจสอบค่าจาก `.env` และชื่อ engine
- Spark S3: ตรวจสอบ AWS keys/region/bucket/prefix
- dbt: ตรวจสอบว่าติดตั้ง `dbt-firebolt` แล้ว โมเดลจะเขียนไปที่ `public.*`

---

## 9) Quick demo flow | ลำดับเดโมแบบรวดเร็ว
1) `docker-compose up -d`
2) เปิด English UI http://localhost:8501 → กด Generate Trades และดู CDC
3) เปิด Thai UI http://localhost:8502 → กด Run Spark Export และดูไฟล์ใน S3
4) กด Run dbt → แสดง `public.transformed1`, `public.transformed2` ใน Firebolt
5) (ตัวเลือก) Trigger Airflow DAG → ตรวจสอบ `public.airflowjob`
