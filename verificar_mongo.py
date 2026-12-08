"""Utilidad para las capturas: muestra los documentos de MongoDB y comprueba el filtro."""
from pymongo import MongoClient

db = MongoClient("mongodb://localhost:27017")["kafka_db"]

print("=== telemetria_enriquecida (Actividad 1) ===")
total1 = db.telemetria_enriquecida.count_documents({})
print(f"Total de documentos: {total1}")
for d in db.telemetria_enriquecida.find({}, {"_id": 0}).limit(15):
    print(d)

print("\n=== alertas_temperatura (Actividad 2) ===")
total2 = db.alertas_temperatura.count_documents({})
menores = db.alertas_temperatura.count_documents({"temperatura": {"$lte": 30}})
print(f"Total de documentos: {total2}")
print(f"Documentos con temperatura <= 30: {menores}  (debe ser 0)")
for d in db.alertas_temperatura.find({}, {"_id": 0}).limit(15):
    print(d)
