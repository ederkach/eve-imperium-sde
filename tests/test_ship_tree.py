import os
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import generate_sde as g

FIXTURE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", "ship_tree")


def build(sde_dir=FIXTURE):
    conn = sqlite3.connect(":memory:")
    g.create_schema(conn)
    g.insert_types(conn, sde_dir)
    g.insert_ship_tree(conn, sde_dir)
    return conn


def count(conn, table):
    return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


class ShipTreeTest(unittest.TestCase):
    def test_tables_filled(self):
        conn = build()
        self.assertEqual(count(conn, "ship_tree_classes"), 3)
        self.assertEqual(count(conn, "ship_tree_factions"), 2)
        self.assertEqual(
            conn.execute("SELECT name, ru_name, zh_name FROM ship_tree_classes WHERE id = 8").fetchone(),
            ("Frigate", "Фрегаты", "护卫舰"))
        self.assertEqual(
            conn.execute("SELECT skill_id, level, display FROM ship_tree_class_prereqs WHERE class_id = 9 AND faction_id = 500001").fetchall(),
            [(3330, 2, 1)])
        self.assertEqual(
            conn.execute("SELECT type_id FROM ship_tree_hulls ORDER BY 1").fetchall(),
            [(603,), (620,), (17619,), (17924,)])
        self.assertEqual(
            conn.execute("SELECT class_id, faction_id, tech_level, meta_level FROM ship_tree_hulls WHERE type_id = 17619").fetchone(),
            (9, 500001, 1, 6))

    def test_missing_files_leave_tables_empty(self):
        with tempfile.TemporaryDirectory() as d:
            conn = build(d)
        for t in ("ship_tree_classes", "ship_tree_class_prereqs", "ship_tree_factions", "ship_tree_hulls"):
            self.assertEqual(count(conn, t), 0)

    def test_generated_db(self):
        path = os.environ.get("SHIP_TREE_DB")
        if not path:
            self.skipTest("set SHIP_TREE_DB to a generated sqlite")
        conn = sqlite3.connect(path)
        self.assertTrue(300 <= count(conn, "ship_tree_hulls") <= 450)
        self.assertTrue(15 <= count(conn, "ship_tree_factions") <= 22)
        self.assertTrue(45 <= count(conn, "ship_tree_classes") <= 65)
        self.assertEqual(conn.execute(
            "SELECT COUNT(*) FROM ship_tree_class_prereqs p LEFT JOIN types t ON t.type_id = p.skill_id WHERE t.type_id IS NULL").fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
