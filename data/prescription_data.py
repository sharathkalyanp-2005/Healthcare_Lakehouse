from pymongo import MongoClient
import os
from faker import Faker
import random
from datetime import datetime,timezone
from dotenv import load_dotenv
from patient_data import pi
from doctor_data import di

# Load environment variables
load_dotenv()
fake = Faker()

mongo_string_connection = os.getenv("MONGO_URL")
database_name = os.getenv("MONGO_DB")

client = MongoClient(mongo_string_connection)
database = client[database_name]
prescription_collection = database["prescriptions"]

prescriptions = []
medicines = [
    "Paracetamol 500mg", "Metformin 850mg", "Amoxicillin 250mg",
    "Amlodipine 5mg", "Cetirizine 10mg", "Omeprazole 20mg",
    "Ibuprofen 400mg", "Losartan 50mg", "Atorvastatin 10mg",
    "Levothyroxine 50mcg", "Azithromycin 500mg", "Clindamycin 300mg",
    "Prednisolone 5mg", "Salbutamol 100mcg", "Furosemide 40mg",
    "Hydrochlorothiazide 25mg", "Warfarin 5mg", "Pantoprazole 40mg",
    "Tramadol 50mg", "Cefuroxime 500mg", "Lorazepam 1mg",
    "Gabapentin 300mg", "Sertraline 50mg", "Doxycycline 100mg",
    "Nitroglycerin 0.3mg", "Clopidogrel 75mg", "Ranitidine 150mg"
]
instructions = ["Take after meals", "Take before meals", "Twice Daily", "Once Daily", "As Prescribed"]
month=10
year=2025
for i in range(1,31):
    current_date=datetime(year,month,i,tzinfo=timezone.utc)
    s=random.randint(7,20)
    timestamp=current_date.strftime("%Y-%m-%d %H:%M:%S")
    for j in range(s):
        prescriptions.append({
            "prescription_id": f"PR{8000+i}",
            "patient_id": random.choice(pi),
            "doctor_id": random.choice(di),
            "medicines": random.sample(medicines, k=random.randint(1,4)),
            "instructions": random.choice(instructions),
            "date": current_date.strftime("%Y-%m-%d"),
            "created_at": timestamp,
            "last_updated": timestamp
        })

      
prescription_collection.insert_many(prescriptions)
