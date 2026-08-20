from pymongo import MongoClient
import os
from faker import Faker
import random
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
from patient_data import pi

# Load environment variables
load_dotenv()
fake = Faker()

# MongoDB connection
mongo_string_connection = os.getenv("MONGO_URL")
database_name = os.getenv("MONGO_DB")

client = MongoClient(mongo_string_connection)
database = client[database_name]
lab_test_collection = database["lab_tests"]

# Generate lab tests data
test_names = [
    "Complete Blood Count (CBC)", "Blood Glucose Test", "HbA1c Test", "Lipid Profile",
    "Liver Function Test (LFT)", "Kidney Function Test (KFT)", "Thyroid Function Test (TFT)",
    "Electrolyte Panel", "Urinalysis", "Stool Test", "ECG", "Echocardiogram", "Chest X-Ray",
    "CT Scan", "MRI", "Ultrasound Abdomen", "Mammography", "Bone Density Scan",
    "Pulmonary Function Test (PFT)", "Allergy Test", "Vitamin D Test", "Iron Studies",
    "Coagulation Profile", "Blood Culture", "COVID-19 PCR Test", "D-Dimer Test",
    "Tumor Marker Test (CEA, CA-125, PSA)", "Hormone Panel (Testosterone, Estrogen, Cortisol)",
    "Cardiac Enzyme Test (Troponin, CK-MB)"
]

month = 10
year = 2025
lab_tests = []

for day in range(1, 31):
    current_date = datetime(year, month, day, tzinfo=timezone.utc)
    num_tests = random.randint(7, 20)  # Random number of tests per day
    timestamp=current_date.strftime("%Y-%m-%d %H:%M:%S")
    for i in range(num_tests):
        lab_tests.append({
            "test_id": f"T{7000 + i}",
            "patient_id": random.choice(pi),
            "doctor_id": f"DR00{random.randint(1,20)}",
            "test_name": random.choice(test_names),
            "result": random.choice(["Normal", "Abnormal", "Requires Further Tests"]),
            "date": current_date.strftime("%Y-%m-%d"),
            "created_at": timestamp,  
            "last_updated": timestamp
        })




lab_test_collection.insert_many(lab_tests)
