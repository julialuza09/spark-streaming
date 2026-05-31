import csv
import os
import random
import time
from datetime import datetime, timedelta

INPUT_DIR = "data/input_stream"
os.makedirs(INPUT_DIR, exist_ok=True)

categories = ["books", "electronics", "food"]
statuses = ["paid", "pending", "cancelled"]


def get_next_batch_number():
    existing_files = os.listdir(INPUT_DIR)

    numbers = []

    for filename in existing_files:
        if filename.startswith("batch_") and filename.endswith(".csv"):
            number_text = filename.replace("batch_", "").replace(".csv", "")
            if number_text.isdigit():
                numbers.append(int(number_text))

    if not numbers:
        return 1

    return max(numbers) + 1


counter = get_next_batch_number()

while True:
    filename = os.path.join(INPUT_DIR, f"batch_{counter}.csv")

    with open(filename, "w", newline="") as file:
        writer = csv.writer(file)

        writer.writerow([
            "event_time",
            "user_id",
            "category",
            "amount",
            "status"
        ])

        for i in range(10):
            delay_minutes = random.choice([0, 1, 2, 12])
            event_time = datetime.now() - timedelta(minutes=delay_minutes)

            writer.writerow([
                event_time.strftime("%Y-%m-%d %H:%M:%S"),
                f"u{random.randint(1, 20):03}",
                random.choice(categories),
                round(random.uniform(10, 300), 2),
                random.choice(statuses)
            ])

    print("Dodano plik:", filename)

    counter += 1
    time.sleep(10)
