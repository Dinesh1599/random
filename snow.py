"""
Snowflake session diagnostic — prints the full session context, then
runs COUNT(*) on the table (with and without secondary roles).

Run this, then run the SAME context query in Snowsight and diff:

    SELECT CURRENT_ACCOUNT(), CURRENT_REGION(), CURRENT_USER(),
           CURRENT_ROLE(), CURRENT_SECONDARY_ROLES(),
           CURRENT_WAREHOUSE(), CURRENT_DATABASE(), CURRENT_SCHEMA();

Usage:
    python snowflake_diagnostic.py MY_DB.MY_SCHEMA.MY_TABLE
"""

import argparse
import os
import sys

import snowflake.connector


def main() -> None:
    parser = argparse.ArgumentParser(description="Snowflake session diagnostic")
    parser.add_argument("table", help="FULLY QUALIFIED table name (DB.SCHEMA.TABLE)")
    args = parser.parse_args()

    if args.table.count(".") != 2:
        sys.exit(
            f"'{args.table}' is not fully qualified. "
            "Use DB.SCHEMA.TABLE so name resolution can't go wrong."
        )

    required = ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"]
    missing = [v for v in required if not os.getenv(v)]
    if missing:
        sys.exit(f"Missing environment variables: {', '.join(missing)}")

    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        role=os.getenv("SNOWFLAKE_ROLE"),
        login_timeout=15,
    )

    try:
        cur = conn.cursor()

        # ---- 1. Session context (compare each line against Snowsight) ----
        cur.execute("""
            SELECT CURRENT_ACCOUNT(), CURRENT_REGION(), CURRENT_USER(),
                   CURRENT_ROLE(), CURRENT_SECONDARY_ROLES(),
                   CURRENT_WAREHOUSE(), CURRENT_DATABASE(), CURRENT_SCHEMA()
        """)
        acct, region, user, role, sec_roles, wh, db, schema = cur.fetchone()

        print("=" * 60)
        print("SESSION CONTEXT  (diff every line against Snowsight)")
        print("=" * 60)
        print(f"  Account          : {acct}")
        print(f"  Region           : {region}")
        print(f"  User             : {user}")
        print(f"  Role             : {role}")
        print(f"  Secondary roles  : {sec_roles}")
        print(f"  Warehouse        : {wh}")
        print(f"  Database         : {db}")
        print(f"  Schema           : {schema}")

        # ---- 2. What kind of object is this, and does the session see it? ----
        db_name, schema_name, table_name = args.table.split(".")
        cur.execute(
            f"SHOW OBJECTS LIKE '{table_name}' IN SCHEMA {db_name}.{schema_name}"
        )
        objects = cur.fetchall()
        print("\n" + "=" * 60)
        print("OBJECT RESOLUTION")
        print("=" * 60)
        if not objects:
            print(f"  !! No object named {table_name} visible in "
                  f"{db_name}.{schema_name} for this session.")
            print("  -> Wrong account, wrong DB/schema, or role lacks visibility.")
        else:
            for obj in objects:
                # SHOW OBJECTS: created_on, name, database, schema, kind, ...
                print(f"  Found: {obj[2]}.{obj[3]}.{obj[1]}  (kind: {obj[4]})")

        # ---- 3. COUNT(*) as-is ----
        print("\n" + "=" * 60)
        print("COUNT(*) RESULTS")
        print("=" * 60)
        cur.execute(f"SELECT COUNT(*) FROM {args.table}")
        (count_plain,) = cur.fetchone()
        print(f"  Primary role only     : {count_plain:,}")

        # ---- 4. COUNT(*) with secondary roles enabled ----
        cur.execute("USE SECONDARY ROLES ALL")
        cur.execute(f"SELECT COUNT(*) FROM {args.table}")
        (count_secondary,) = cur.fetchone()
        print(f"  With secondary roles  : {count_secondary:,}")

        # ---- 5. Interpretation ----
        print("\n" + "=" * 60)
        print("INTERPRETATION")
        print("=" * 60)
        if count_plain == 0 and count_secondary > 0:
            print("  Row access is granted via a SECONDARY role.")
            print("  -> Fix: run \"USE SECONDARY ROLES ALL\" after connecting")
            print("     in your download script.")
        elif count_plain == 0 and count_secondary == 0:
            print("  Session sees the object but 0 rows either way.")
            print("  -> Compare Account/DB/Schema above with Snowsight; if all")
            print("     match, a row access policy is filtering this session —")
            print("     ask the data owner what the policy keys on.")
        else:
            print(f"  Looks good — {count_plain:,} rows visible.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()