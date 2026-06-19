# yutthakai-ecommerce-airflow-pipeline

โปรเจกต์ **End-to-End Data Pipeline** สำหรับดึงข้อมูลการสั่งซื้อ E-commerce จาก API และจัดการข้อมูลให้พร้อมสำหรับการวิเคราะห์ โดยใช้ Apache Airflow เป็นตัวควบคุมการทำงาน (Orchestration)

## 🛠️ Tech Stack
* **Orchestration**: Apache Airflow
* **Programming Language**: Python
* **Data Processing**: Pandas
* **Infrastructure**: Docker (Airflow in container)
* **Cloud Integration**: Google Cloud Storage (GCS)
* **Version Control**: Git & GitHub

## 🚀 Pipeline Overview
ท่อส่งข้อมูลของโปรเจกต์นี้ทำงานตามขั้นตอนดังนี้:
1. **Extract**: ดึงข้อมูลรายการสั่งซื้อ (Orders) จาก REST API
2. **Transform**: 
   - เปลี่ยนชื่อคอลัมน์ให้อยู่ในรูปแบบ lowercase เพื่อความสม่ำเสมอ
   - เพิ่มข้อมูล `processed_at` เพื่อบันทึกเวลาที่ประมวลผล
   - บันทึกผลลัพธ์เป็นไฟล์ `.csv` ที่พร้อมใช้งาน
3. **Load**: เชื่อมต่อและสร้าง Bucket บน Google Cloud Storage โดยอัตโนมัติ (Infrastructure as Code)

## 📁 Project Structure
```text
├── dags/
│   └── ecommerce_pipeline.py  # โค้ดหลักของ Airflow DAG
├── docker-compose.yaml        # ไฟล์ตั้งค่า Docker สำหรับรัน Airflow
├── .gitignore                 # กำหนดไฟล์ที่ไม่ต้องการอัปโหลดขึ้น GitHub
└── README.md                  # คำอธิบายโปรเจกต์
