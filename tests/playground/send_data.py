"""Send a stream of random inserts, updates and deletes to SHOP.ORDERS.

    python tests/playground/send_data.py --count 200 --rate 10
    python tests/playground/send_data.py            # runs until Ctrl+C

Needs python-oracledb (already a project dependency: pip install -e .).
At the end it prints the table's row count and amount total, so you can compare them with ClickHouse.
"""

import argparse
import random
import time

import oracledb

CUSTOMERS = ["alice", "bob", "carol", "dave", "erin", "frank", "grace", "heidi"]
STATUSES = ["NEW", "PAID", "SHIPPED", "CANCELLED"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=1521)
    parser.add_argument("--service", default="ORCLPDB1")
    parser.add_argument("--user", default="SHOP")
    parser.add_argument("--password", default="ShopDemo_2026")
    parser.add_argument("--count", type=int, default=0, help="number of changes to send (0 = until Ctrl+C)")
    parser.add_argument("--rate", type=float, default=5, help="changes per second")
    args = parser.parse_args()

    conn = oracledb.connect(user=args.user, password=args.password, host=args.host, port=args.port, service_name=args.service)
    cur = conn.cursor()
    cur.execute("SELECT NVL(MAX(ORDER_ID), 0) FROM ORDERS")
    next_id = cur.fetchone()[0] + 1
    sent = {"insert": 0, "update": 0, "delete": 0}
    try:
        while not args.count or sum(sent.values()) < args.count:
            roll = random.random()
            cur.execute("SELECT ORDER_ID FROM ORDERS SAMPLE (50) FETCH FIRST 1 ROWS ONLY")
            existing = cur.fetchone()
            if roll < 0.6 or existing is None:
                cur.execute(
                    "INSERT INTO ORDERS VALUES (:1, :2, :3, 'NEW', SYSTIMESTAMP)",
                    [next_id, random.choice(CUSTOMERS), round(random.uniform(5, 500), 2)],
                )
                next_id += 1
                sent["insert"] += 1
            elif roll < 0.9:
                cur.execute(
                    "UPDATE ORDERS SET STATUS = :1, AMOUNT = AMOUNT + :2 WHERE ORDER_ID = :3",
                    [random.choice(STATUSES), round(random.uniform(-5, 20), 2), existing[0]],
                )
                sent["update"] += 1
            else:
                cur.execute("DELETE FROM ORDERS WHERE ORDER_ID = :1", [existing[0]])
                sent["delete"] += 1
            conn.commit()
            if sum(sent.values()) % 50 == 0:
                print(f"sent {sent}")
            time.sleep(1 / args.rate)
    except KeyboardInterrupt:
        pass
    cur.execute("SELECT COUNT(*), SUM(AMOUNT) FROM ORDERS")
    rows, total = cur.fetchone()
    print(f"done: {sent}")
    print(f"Oracle SHOP.ORDERS now has {rows} rows, SUM(AMOUNT) = {total}")
    conn.close()


if __name__ == "__main__":
    main()
