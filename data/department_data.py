from pymongo import MongoClient
import os
from faker import Faker
import random
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv

# Load environment variables
load_dotenv()
fake = Faker()

# MongoDB connection
mongo_string_connection = os.getenv("MONGO_URL")
database_name = os.getenv("MONGO_DB")

client = MongoClient(mongo_string_connection)
database = client[database_name]
department_collection = database["departments"]

# -----------------------------
# Configuration
# -----------------------------
hospital_ids = [f"H{1000 + i}" for i in range(30)]  # 30 hospitals
department_names = [
    "Cardiology", "Neurology", "Orthopedics", "Pediatrics",
    "Oncology", "Dermatology", "Psychiatry", "Gastroenterology",
    "Nephrology", "Endocrinology", "Pulmonology", "Urology",
    "Ophthalmology", "ENT", "Gynecology", "Radiology",
    "Pathology", "Emergency Medicine", "Anesthesiology",
    "General Surgery", "Plastic Surgery", "Hematology",
    "Rheumatology", "Infectious Diseases", "Geriatrics"
]

month = 10
year = 2025
departments = []
department_result={}
# -----------------------------
# Generate 7-20 departments per hospital
# -----------------------------
for hospital_id in hospital_ids:
    num_departments = random.randint(7, 20)
    sampled_depts = random.sample(department_names, num_departments)
    for i, dept_name in enumerate(sampled_depts, start=1):
        # Random timezone offset
        tz_offset_minutes = random.randint(-12 * 60, 14 * 60)
        tz = timezone(timedelta(minutes=tz_offset_minutes))
        
        # Random creation date
        day = random.randint(1, 30)
        current_date = datetime(year, month, day,tzinfo=timezone.utc)
        timestamp=current_date.strftime("%Y-%m-%d %H:%M:%S")
        dept_id = f"{hospital_id}_DEP{i:02d}"
        if dept_name not in department_result.keys():
            department_result[dept_name]=dept_id
        departments.append({
            "department_id": department_result[dept_name],
            "department_name": dept_name,
            "department_head": fake.name(),
            "hospital_id": hospital_id,
            "created_at": timestamp,
            "last_updated": timestamp
        })
        


department_collection.insert_many(departments)
