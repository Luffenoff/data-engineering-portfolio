import sqlite3

conn = sqlite3.connect("crm.db")
conn.executescript("""
DROP TABLE IF EXISTS orders;
CREATE TABLE orders (id INTEGER, customer_id INTEGER, email TEXT, amount REAL, created_at TEXT);
INSERT INTO orders VALUES
(1, 101, 'a@x.ru',  500.0, '2026-11-01'),
(2, 101, 'a@x.ru',  300.0, '2026-11-15'),
(3, 102, 'b@x.ru', 1200.0, '2026-11-03'),
(4, 103, NULL,      150.0, '2026-11-05'),
(5, 103, NULL,      -50.0, '2026-11-20'),
(6, 104, 'c@x.ru',    0.0, '2026-11-07'),
(7, 105, 'a@x.ru',  700.0, '2026-11-09'),
(8, 106, 'd@x.ru', 9000.0, '2026-13-01'),
(9, 102, 'b@x.ru',  400.0, '2026-11-25'),
(10,107, 'e@x.ru',   NULL, '2026-11-26');
""")
conn.commit()
print("ok")


def run(title, sql):
    print("\n" + title)
    for row in conn.execute(sql):
        print(" ", row)

run("1. подозрительные суммы", """
    SELECT id, customer_id, amount
    FROM orders
    WHERE amount =<0      -- плохие значения: меньше или равно нулю
       OR amount IS NULL      -- пустая сумма (NULL)
       OR amount > 10000  -- слишком большая, выбери порог
""")