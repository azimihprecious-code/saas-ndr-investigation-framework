import os
import sqlite3
import pandas as pd


def load_star_schema(db_path, csv_paths):
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()

    cur.executescript("""
    DROP TABLE IF EXISTS fact_subscription_events;
    DROP TABLE IF EXISTS dim_accounts;
    DROP TABLE IF EXISTS dim_plans;
    DROP TABLE IF EXISTS dim_date;

    CREATE TABLE dim_accounts (
        account_id TEXT PRIMARY KEY,
        segment TEXT,
        is_internal_test INTEGER
    );

    CREATE TABLE dim_plans (
        plan_id TEXT PRIMARY KEY,
        plan_name TEXT,
        base_price_per_seat_usd REAL
    );

    CREATE TABLE dim_date (
        date_id INTEGER PRIMARY KEY,
        fiscal_year INTEGER,
        fiscal_quarter TEXT,
        quarter_order INTEGER
    );

    CREATE TABLE fact_subscription_events (
        event_id TEXT PRIMARY KEY,
        account_id TEXT,
        plan_id TEXT,
        event_date_id INTEGER,
        event_type TEXT,
        arr_change_usd REAL,
        FOREIGN KEY (account_id) REFERENCES dim_accounts(account_id),
        FOREIGN KEY (plan_id) REFERENCES dim_plans(plan_id),
        FOREIGN KEY (event_date_id) REFERENCES dim_date(date_id)
    );
    """)

    for table_name, file_path in csv_paths.items():
        df = pd.read_csv(file_path)
        df.to_sql(table_name, conn, if_exists="append", index=False)

    conn.commit()
    return conn


def compute_retention_metrics(conn, output_csv_path):
    query = """
    WITH quarterly_flows AS (
        SELECT
            d.fiscal_year,
            d.fiscal_quarter,
            d.quarter_order,
            SUM(CASE WHEN f.event_type = 'new' THEN f.arr_change_usd ELSE 0 END) AS new_arr,
            SUM(CASE WHEN f.event_type = 'expansion' THEN f.arr_change_usd ELSE 0 END) AS expansion_arr,
            SUM(CASE WHEN f.event_type = 'contraction' THEN ABS(f.arr_change_usd) ELSE 0 END) AS contraction_arr,
            SUM(CASE WHEN f.event_type = 'churn' THEN ABS(f.arr_change_usd) ELSE 0 END) AS churn_arr,
            SUM(CASE WHEN f.event_type = 'reactivation' THEN f.arr_change_usd ELSE 0 END) AS reactivation_arr,
            SUM(f.arr_change_usd) AS net_arr_change
        FROM fact_subscription_events f
        JOIN dim_accounts a ON f.account_id = a.account_id
        JOIN dim_date d ON f.event_date_id = d.date_id
        WHERE a.is_internal_test = 0
        GROUP BY d.fiscal_year, d.fiscal_quarter, d.quarter_order
    ),
    starting_arr_calc AS (
        SELECT
            fiscal_year,
            fiscal_quarter,
            quarter_order,
            COALESCE(
                SUM(net_arr_change) OVER (
                    ORDER BY fiscal_year, quarter_order
                    ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                ),
                0
            ) AS starting_arr,
            new_arr,
            expansion_arr,
            contraction_arr,
            churn_arr,
            reactivation_arr
        FROM quarterly_flows
    )
    SELECT
        fiscal_year,
        fiscal_quarter,
        ROUND(starting_arr, 2) AS starting_arr,
        ROUND(expansion_arr, 2) AS expansion_arr,
        ROUND(contraction_arr, 2) AS contraction_arr,
        ROUND(churn_arr, 2) AS churn_arr,
        CASE
            WHEN starting_arr > 0 THEN ROUND(((starting_arr + expansion_arr - contraction_arr - churn_arr) / starting_arr) * 100, 2)
            ELSE NULL
        END AS ndr_pct,
        CASE
            WHEN starting_arr > 0 THEN ROUND(((starting_arr - contraction_arr - churn_arr) / starting_arr) * 100, 2)
            ELSE NULL
        END AS gdr_pct
    FROM starting_arr_calc
    ORDER BY fiscal_year, quarter_order;
    """

    results_df = pd.read_sql_query(query, conn)
    results_df.to_csv(output_csv_path, index=False)
    return results_df


def run_pipeline(data_dir="data", db_path="cloudflow_warehouse.db", output_csv="ndr_gdr_quarterly_report.csv"):
    csv_paths = {
        "dim_accounts": os.path.join(data_dir, "dim_accounts.csv"),
        "dim_plans": os.path.join(data_dir, "dim_plans.csv"),
        "dim_date": os.path.join(data_dir, "dim_date.csv"),
        "fact_subscription_events": os.path.join(data_dir, "fact_subscription_events.csv"),
    }

    conn = load_star_schema(db_path, csv_paths)
    report_df = compute_retention_metrics(conn, output_csv)
    conn.close()
    return report_df


if __name__ == "__main__":
    summary = run_pipeline()
    print(summary.to_string(index=False))
