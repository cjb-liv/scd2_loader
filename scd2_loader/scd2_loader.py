import os
from datetime import datetime, timedelta
import pandas as pd
from sqlalchemy import create_engine, text, inspect

class SCD2Loader:
    def __init__(self, config):
        self.config = config
        self.parquet_folder = config["parquet_folder"]
        self.table_name = config["table_name"]
        self.primary_key = config["primary_key"]
        self.engine = create_engine(config["database_uri"])
        self.scd2_table = pd.DataFrame()  # defer until table is ready

    def _load_existing_table(self):
        try:
            return pd.read_sql(f"SELECT * FROM {self.table_name}", self.engine)
        except Exception:
            return pd.DataFrame()

    def _load_processed_files(self):
        if not os.path.exists(self.config["processed_log"]):
            return set()
        with open(self.config["processed_log"], "r") as f:
            return set(line.strip() for line in f)

    def _log_processed_file(self, filename):
        with open(self.config["processed_log"], "a") as f:
            f.write(filename + "\n")

    def _get_unprocessed_files(self):
        all_files = sorted(
            [f for f in os.listdir(self.parquet_folder) if f.endswith(".parquet")]
        )
        processed = self._load_processed_files()
        return [f for f in all_files if f not in processed]

    def _read_snapshot(self, file):
        df = pd.read_parquet(os.path.join(self.parquet_folder, file))
        snapshot_date = datetime.strptime(file.replace(".parquet", ""), "%Y-%m-%d")
        df["valid_from"] = snapshot_date
        df["valid_to"] = pd.NaT
        df["is_current"] = True
        return df, snapshot_date

    def _ensure_table_exists(self, df):
        inspector = inspect(self.engine)
        if not inspector.has_table(self.table_name):
            print(f"⚠️ Table '{self.table_name}' does not exist. Creating it...")
            df.head(0).to_sql(self.table_name, self.engine, index=False)

    def _detect_changes(self, snapshot_df):
        merged = snapshot_df.merge(
            self.scd2_table[self.scd2_table["is_current"] == True],
            on=self.primary_key,
            how="left",
            suffixes=('', '_db')
        )
        insert_rows, expire_keys = [], []

        for _, row in merged.iterrows():
            db_row = row[[col + "_db" for col in snapshot_df.columns if col not in ['valid_from', 'valid_to', 'is_current']]].dropna()
            new_row = row[[col for col in snapshot_df.columns if col not in ['valid_from', 'valid_to', 'is_current']]]
            if pd.isna(row[self.primary_key + "_db"]):
                insert_rows.append(row[snapshot_df.columns])
            elif not new_row.equals(db_row.rename(lambda x: x.replace("_db", ""))):
                insert_rows.append(row[snapshot_df.columns])
                expire_keys.append(row[self.primary_key])

        return pd.DataFrame(insert_rows), expire_keys

    def _expire_old_versions(self, keys, snapshot_date):
        with self.engine.begin() as conn:
            for key in keys:
                conn.execute(text(f"""
                    UPDATE {self.table_name}
                    SET valid_to = :valid_to, is_current = 0
                    WHERE {self.primary_key} = :key AND is_current = 1
                """), {
                    "valid_to": snapshot_date - timedelta(days=1),
                    "key": key
                })

    def _write_new_rows(self, df):
        if not df.empty:
            df.to_sql(self.table_name, self.engine, if_exists="append", index=False)

    def process_all_snapshots(self):
        new_files = self._get_unprocessed_files()
        if not new_files:
            print("✅ No new snapshot files to process.")
            return

        for file in new_files:
            print(f"🟡 Processing {file}")
            snapshot_df, snapshot_date = self._read_snapshot(file)

            if self.scd2_table.empty:
                self._ensure_table_exists(snapshot_df)
                self._write_new_rows(snapshot_df)
                self.scd2_table = self._load_existing_table()
                self._log_processed_file(file)
                continue

            new_rows, expire_keys = self._detect_changes(snapshot_df)

            if expire_keys:
                self._expire_old_versions(expire_keys, snapshot_date)

            self._write_new_rows(new_rows)
            if not new_rows.empty:
                self.scd2_table = pd.concat([self.scd2_table, new_rows], ignore_index=True)

            self._log_processed_file(file)
            print(f"✅ Done with {file}")
