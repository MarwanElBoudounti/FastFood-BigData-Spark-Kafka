"""Genere restaurants.json (200 lignes, format JSON Lines) si vous n'avez pas le fichier du prof."""
import json, random

random.seed(42)
CITIES = {  # ville: (lat, lon) centre
    "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811),
    "Tanger": (35.7595, -5.8340),
}
CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "pasta", "grillades", "healthy"]

with open("/data/restaurants.json", "w", encoding="utf-8") as f:
    for i in range(1, 201):
        city = list(CITIES)[(i - 1) % 4]
        lat, lon = CITIES[city]
        row = {
            "restaurant_id": f"R-{i:03d}",
            "name": f"Resto {i:03d}",
            "city": city,
            "category": random.choice(CATEGORIES),
            "latitude": round(lat + random.uniform(-0.05, 0.05), 6),
            "longitude": round(lon + random.uniform(-0.05, 0.05), 6),
        }
        f.write(json.dumps(row, ensure_ascii=False) + "\n")
print("restaurants.json ecrit dans /data (200 lignes)")
