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
# Test MongoDB connection
try:
    client.server_info()
    print("MongoDB connection successful!")
except Exception as e:
    print(f"MongoDB connection failed: {e}")
    exit(1)

database = client[database_name]
patient_collection = database["patients"]

# Config
month = 10
year = 2025
patients = []
pi = []
la=[]
for day in range(1, 31):
    num_patients = random.randint(7, 20)
    current_date = datetime(year, month, day, tzinfo=timezone.utc)
    for i in range(num_patients):
        gender = random.choice(["Male", "Female"])
        name = fake.name_male() if gender == "Male" else fake.name_female()
        patient_id = f"P{day}{i:04d}"
        timestamp = current_date.strftime("%Y-%m-%d %H:%M:%S")  

        patients.append({
            "patient_id": patient_id,
            "name": name,
            "gender": gender,
            "dob": fake.date_of_birth(minimum_age=20, maximum_age=80).strftime("%Y-%m-%d"),
            "phone": f"+91-{random.randint(6000000000, 9999999999)}",
            "address": fake.address(),
            "blood_group": random.choice(["O+", "A+", "B+", "AB+", "O-", "A-", "B-", "AB-"]),
            "last_appointment": current_date,
            "created_at": timestamp,
            "last_updated": timestamp
        })
        pi.append(patient_id)
        la.append(current_date)


patient_collection.insert_many(patients)
