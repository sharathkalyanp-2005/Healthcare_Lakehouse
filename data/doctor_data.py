from pymongo import MongoClient
import os
from faker import Faker
import random
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
from department_data import department_result

# Load environment variables
load_dotenv()
fake = Faker()

# MongoDB connection
mongo_string_connection = os.getenv("MONGO_URL")
database_name = os.getenv("MONGO_DB")

client = MongoClient(mongo_string_connection)
database = client[database_name]
doctor_collection = database["doctors"]


# Doctor specializations
specializations = list(department_result.keys())

month = 10
year = 2025
doctors = []
di = []

# Generate doctors day-wise
for day in range(1, 31):
    current_date = datetime(year, month, day,tzinfo=timezone.utc)
    timestamp=current_date.strftime("%Y-%m-%d %H:%M:%S")
    num_doctors = random.randint(7, 20)  # 7–20 doctors working that day

    for i in range(num_doctors):
        gender = random.choice(["Male", "Female"])
        name = fake.name_male() if gender == "Male" else fake.name_female()
        en = name.lower().replace(" ", "")
        email = f"{en}@gmail.com"
        specialization = random.choice(specializations)
        doctor_id = f"DR{1000 + random.randint(1, 9999)}"

        doctors.append({
            "doctor_id": doctor_id,
            "doctor_name": name,
            "gender": gender,
            "specialization": specialization,
            "phone": f"+91-{random.randint(6000000000, 9999999999)}",
            "email": email,
            "department_id": department_result[specialization],
            "date": current_date.strftime("%Y-%m-%d"),  
            "created_at": timestamp,
            "last_updated": timestamp
        })
        di.append(doctor_id)


doctor_collection.insert_many(doctors)
