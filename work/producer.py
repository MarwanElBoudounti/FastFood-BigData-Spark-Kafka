"""
Generateur de commandes FastFood.ma

Mode fichier :
python producer.py --mode file --n 50000 --out /data/orders_history.jsonl

Mode Kafka :
python producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --topic orders
"""

import argparse
import json
import random
import time
import uuid

from datetime import datetime, timedelta, timezone


# ==========================================================
# 1. Configuration des villes
# ==========================================================

CODES = {
    "Casablanca": "CAS",
    "Rabat": "RAB",
    "Marrakech": "MAR",
    "Tanger": "TAN"
}


# ==========================================================
# 2. Conversion de la date au format ISO
# ==========================================================

def iso(ts):
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


# ==========================================================
# 3. Chargement des restaurants
# ==========================================================

def load_restaurants(path):

    with open(path, encoding="utf-8") as f:

        restaurants = [
            json.loads(line)
            for line in f
            if line.strip()
        ]

    if not restaurants:
        raise ValueError("Le fichier restaurants.json est vide.")

    return restaurants


# ==========================================================
# 4. Generation d'une nouvelle commande
# ==========================================================

def new_order(rests, order_no):

    r = random.choice(rests)

    items = random.randint(1, 6)

    return {

        "order_id": f"ORD-{order_no:07d}",

        "restaurant_id": r["restaurant_id"],

        "customer_id": f"C-{random.randint(1, 10000):05d}",

        "city": r["city"],

        "amount_mad": round(
            items * random.uniform(25, 65),
            2
        ),

        "items_count": items,

        "distance_km": round(
            random.uniform(0.5, 9.0),
            1
        ),

        "courier_id": (
            f"L-{CODES[r['city']]}-"
            f"{random.randint(1, 30):02d}"
        )

    }


# ==========================================================
# 5. Cycle de vie d'une commande
# ==========================================================

def lifecycle():

    """
    12 % des commandes sont annulees.
    88 % des commandes suivent le cycle normal.
    """

    if random.random() < 0.12:

        return [
            "CREATED",
            "CANCELLED"
        ]

    return [
        "CREATED",
        "PICKED_UP",
        "DELIVERED"
    ]


# ==========================================================
# 6. Simulation des retards et des doublons
# ==========================================================

def emit(order, status, ts):

    """
    Simulation de situations reelles :

    - 5 % des evenements sont en retard.
    - Retard compris entre 1 et 15 minutes.
    - 2 % des evenements sont dupliques.
    """

    ev_ts = ts

    # Simulation des evenements en retard

    if random.random() < 0.05:

        ev_ts = ts - timedelta(
            seconds=random.randint(60, 900)
        )

    # Creation de l'evenement JSON

    ev = {

        **order,

        "status": status,

        "event_time": iso(ev_ts)

    }

    out = [ev]

    # Simulation des doublons

    if random.random() < 0.02:

        out.append(dict(ev))

    return out


# ==========================================================
# 7. Mode fichier JSONL - Parties 2 et 3
# ==========================================================

def run_file(args, rests):

    print("========================================")
    print("Generation du fichier historique")
    print("========================================")

    ts = datetime.now(timezone.utc) - timedelta(days=7)

    n = 0

    order_no = 1

    with open(args.out, "w", encoding="utf-8") as f:

        while n < args.n:

            order = new_order(rests, order_no)

            order_no += 1

            for st in lifecycle():

                ts += timedelta(
                    seconds=random.randint(5, 60)
                )

                for ev in emit(order, st, ts):

                    if n < args.n:

                        f.write(
                            json.dumps(
                                ev,
                                ensure_ascii=False
                            ) + "\n"
                        )

                        n += 1

    print(f"{n} evenements ecrits dans {args.out}")

    print("Generation terminee avec succes.")


# ==========================================================
# 8. Mode Kafka - Parties 4 et 5
# ==========================================================

def run_kafka(args, rests):

    from kafka import KafkaProducer

    print("========================================")
    print("DEMARRAGE DU PRODUCTEUR KAFKA")
    print("========================================")

    print("Bootstrap Server :", args.bootstrap)

    print("Topic :", args.topic)

    print("Debit cible :", args.rate, "evenements/seconde")

    print("Nombre de restaurants :", len(rests))

    # Creation du producteur Kafka

    prod = KafkaProducer(

        bootstrap_servers=args.bootstrap,

        value_serializer=lambda v: json.dumps(
            v,
            ensure_ascii=False
        ).encode("utf-8"),

        key_serializer=lambda k: k.encode("utf-8"),

        acks="all",

        retries=3

    )

    # ======================================================
    # Generation d'un prefixe unique a chaque demarrage
    # ======================================================

    prefix = uuid.uuid4().hex[:12]

    print("Identifiant de session :", prefix)

    print("Connexion Kafka initialisee.")

    print("Envoi des commandes en cours...")

    print("Appuyez sur CTRL+C pour arreter.")

    print("========================================")

    # Liste des commandes en cours

    pending = []

    # Numero de commande

    order_no = 1

    # Nombre d'evenements envoyes

    sent = 0

    try:

        while True:

            # Creation d'une nouvelle commande

            if not pending or random.random() < 0.4:

                o = new_order(rests, order_no)

                # Ajout du prefixe unique a order_id

                o["order_id"] = (
                    prefix + "-" + o["order_id"]
                )

                order_no += 1

                # Ajout de la commande et de son cycle de vie

                pending.append(
                    (o, lifecycle())
                )

            # Selection aleatoire d'une commande en cours

            i = random.randrange(len(pending))

            order, states = pending[i]

            # Recuperation du prochain statut

            st = states.pop(0)

            # Suppression des commandes terminees

            if not states:

                pending.pop(i)

            # Generation et envoi des evenements

            for ev in emit(
                order,
                st,
                datetime.now(timezone.utc)
            ):

                # Envoi vers le topic Kafka

                future = prod.send(

                    args.topic,

                    key=ev["order_id"],

                    value=ev

                )

                # Attendre la confirmation de Kafka

                future.get(timeout=10)

                sent += 1

                # Affichage tous les 200 evenements

                if sent % 200 == 0:

                    print(
                        f"{sent} evenements envoyes "
                        f"| Topic : {args.topic} "
                        f"| Ville : {ev['city']} "
                        f"| Statut : {ev['status']}",
                        flush=True
                    )

                # Controle du debit d'envoi

                time.sleep(1.0 / args.rate)

    except KeyboardInterrupt:

        print("\nArret demande par l'utilisateur.")

    except Exception as e:

        print("\nErreur Kafka :", e)

        raise

    finally:

        print("Fermeture du producteur Kafka...")

        prod.flush()

        prod.close()

        print("========================================")

        print("Total evenements envoyes :", sent)

        print("Producteur Kafka arrete.")

        print("========================================")


# ==========================================================
# 9. Programme principal
# ==========================================================

if __name__ == "__main__":

    p = argparse.ArgumentParser(

        description="Generateur de commandes FastFood.ma"

    )

    p.add_argument(

        "--mode",

        choices=["file", "kafka"],

        required=True

    )

    p.add_argument(

        "--n",

        type=int,

        default=50000

    )

    p.add_argument(

        "--rate",

        type=float,

        default=20

    )

    p.add_argument(

        "--out",

        default="/data/orders_history.jsonl"

    )

    p.add_argument(

        "--restaurants",

        default="/data/restaurants.json"

    )

    p.add_argument(

        "--bootstrap",

        default="kafka:9092"

    )

    p.add_argument(

        "--topic",

        default="orders"

    )

    # Lecture des arguments

    a = p.parse_args()

    if a.rate <= 0:

        p.error("--rate doit etre superieur a zero")

    if a.n <= 0:

        p.error("--n doit etre superieur a zero")

    # Chargement des restaurants

    rs = load_restaurants(a.restaurants)

    # Choix du mode d'execution

    if a.mode == "file":

        run_file(a, rs)

    else:

        run_kafka(a, rs)