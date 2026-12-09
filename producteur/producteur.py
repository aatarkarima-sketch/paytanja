import json, random, time, uuid
from datetime import datetime, timezone
from confluent_kafka import Producer

VILLES = {
    "Tanger": (35.7595, -5.8340), "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),  "Marrakech": (31.6295, -7.9811),
    "Fès": (34.0331, -5.0003),    "Agadir": (30.4278, -9.5981),
}
CARTES = [f"C{i:04d}" for i in range(500)]
COMMERCANTS = [f"M{i:03d}" for i in range(100)]
_rng = random.Random(42)
MOYENNE = {c: _rng.uniform(50, 300) for c in CARTES}
CIBLE_TPS = 25

producer = Producer({
    "bootstrap.servers": "localhost:9092,localhost:9094,localhost:9096",
    "acks": "all",
    "enable.idempotence": True,
    "compression.type": "lz4",
    "linger.ms": 5,
})

def erreur(err, msg):
    if err:
        print(f"Échec d'envoi : {err}")

def tx(carte, montant=None, ville=None, fraude=None):
    ville = ville or random.choice(list(VILLES))
    lat, lon = VILLES[ville]
    m = montant if montant is not None else \
        max(1.0, random.gauss(MOYENNE[carte], MOYENNE[carte] * 0.2))
    return {
        "tx_id": str(uuid.uuid4()), "carte_id": carte,
        "montant": round(m, 2), "ville": ville, "lat": lat, "lon": lon,
        "commercant_id": random.choice(COMMERCANTS),
        "event_time": datetime.now(timezone.utc).isoformat(),
        "fraude_injectee": fraude,
    }

def envoyer(t):
    producer.produce("transactions", key=t["carte_id"],
                     value=json.dumps(t), callback=erreur)
    producer.poll(0)

try:
    n = 0
    debut = time.time()
    while True:
        carte = random.choice(CARTES)
        r = random.random()
        if r < 0.01:        # montant anormal : 12 à 20 fois la moyenne
            envoyer(tx(carte, montant=MOYENNE[carte] * random.uniform(12, 20),
                       fraude="montant_anormal"))
            n += 1
        elif r < 0.02:      # rafale : 8 transactions rapprochées
            ville = random.choice(list(VILLES))
            for _ in range(8):
                envoyer(tx(carte, ville=ville, fraude="rafale"))
                time.sleep(0.2)
            n += 8
        else:
            envoyer(tx(carte))
            n += 1
        attendu = n / CIBLE_TPS
        ecoule = time.time() - debut
        if attendu > ecoule:
            time.sleep(attendu - ecoule)
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
    print("Producteur arrêté proprement.")
