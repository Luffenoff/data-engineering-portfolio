import sqlite3


conn = sqlite3.connect("crm.db")
conn.executescript("""
DROP TABLE IF NOT EXISTS orders;
CREATE TABLE orders (id, INTEGER, customer_id INTEGER)






