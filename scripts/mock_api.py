"""Mini API Flask qui simule des paiements en temps réel."""
from flask import Flask, jsonify
import random

app = Flask(__name__)

TYPES = ["CASH_OUT", "TRANSFER", "PAYMENT", "DEBIT"]
NAMES = [f"C{random.randint(100000, 999999)}" for _ in range(50)]


@app.route("/current-transactions")
def transactions():
    txns = []
    for _ in range(random.randint(3, 10)):
        is_fraud = random.random() < 0.05
        amount = round(random.uniform(50000, 500000) if is_fraud else random.uniform(100, 50000), 2)
        old_bal = round(random.uniform(0, 100000), 2)
        txns.append({
            "step": random.randint(1, 743),
            "type": random.choice(["CASH_OUT", "TRANSFER"] if is_fraud else TYPES),
            "amount": amount,
            "nameOrig": random.choice(NAMES),
            "nameDest": random.choice(NAMES),
            "oldbalanceOrg": old_bal,
            "newbalanceOrig": round(max(0, old_bal - amount), 2),
            "oldbalanceDest": round(random.uniform(0, 200000), 2),
            "newbalanceDest": round(random.uniform(0, 300000), 2),
        })
    return jsonify(txns)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5050)
