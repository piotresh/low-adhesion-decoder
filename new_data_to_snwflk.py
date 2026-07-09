import time
import os
import pandas as pd
import snowflake.connector as sc
from snowflake.connector.pandas_tools import write_pandas
import configparser
from threading import Lock, Thread, Event

class Pipeline:
    def __init__(self, config_path):
        self.config = self._load_config(config_path)
        self.conn = self._get_snowflake_connection()
        self.batch_dataframes = []
        self.batch_lock = Lock()
        self.shutdown_event = Event()
        self.upload_interval_seconds = self.config.getint('SETTINGS', 'upload_interval_seconds', fallback=300)
        self.uploader_thread = Thread(target=self._timed_uploader, daemon=True)
        # self.uploader_thread.start()

    def _load_config(self, config_path):
        parser = configparser.ConfigParser()
        if not os.path.exists(config_path):
            raise FileNotFoundError(f"Config file not found at {config_path}")
        parser.read(config_path)
        return parser

    def _get_snowflake_connection(self):
        print("Attempting to connect to Snowflake...")
        try:
            conn = sc.connect(
                account=self.config['SNOWFLAKE']['account'],
                user=self.config['SNOWFLAKE']['user'],
                private_key_file=self.config['SNOWFLAKE']['private_key_file'],
                private_key_file_pwd=self.config['SNOWFLAKE']['private_key_file_pwd'],
                warehouse=self.config['SNOWFLAKE']['warehouse'],
                database=self.config['SNOWFLAKE']['database'],
                schema=self.config['SNOWFLAKE']['schema'],
                role=self.config['SNOWFLAKE']['role']
            )
            print("Snowflake connection successful.")
            return conn
        except Exception as e:
            print(f"FATAL: Could not connect to Snowflake. Error: {e}")
            raise

    def _timed_uploader(self):
        while not self.shutdown_event.is_set():
            self.shutdown_event.wait(self.upload_interval_seconds)
            if not self.shutdown_event.is_set():
                print("[Uploader] Timed upload triggered...")
                try:
                    self.process_and_upload_batch()
                except Exception as e:
                    print(f"[Uploader] ERROR during timed upload: {e}")

    def add_to_batch(self, df):
        with self.batch_lock:
            self.batch_dataframes.append(df)

    def _get_existing_entry_ids(self, table_name, ids_to_check):
        if not self.conn or not ids_to_check:
            return set()
        cursor = self.conn.cursor()
        existing_ids = set()
        chunk_size = 16000
        try:
            for i in range(0, len(ids_to_check), chunk_size):
                chunk = ids_to_check[i:i + chunk_size]
                placeholders = ', '.join(['%s'] * len(chunk))
                query = f'SELECT "ENTRY_ID" FROM "{table_name}" WHERE "ENTRY_ID" IN ({placeholders})'
                cursor.execute(query, tuple(chunk))
                existing_ids.update(row[0] for row in cursor.fetchall())
        finally:
            cursor.close()
        return existing_ids

    def process_and_upload_batch(self):
        with self.batch_lock:
            if not self.batch_dataframes:
                print("[Uploader] No data in batch to upload.")
                return
            to_upload = pd.concat(self.batch_dataframes, ignore_index=True)
            self.batch_dataframes.clear()

        if to_upload.empty:
            print("[Uploader] Drained a batch but it was empty.")
            return

        try:
            to_upload.columns = to_upload.columns.str.upper()
            if "ENTRY_ID" not in to_upload.columns:
                print("[Uploader] Batch missing required column 'ENTRY_ID'. Skipping upload.")
                return

            valid_mask = to_upload["ENTRY_ID"].notna() & (to_upload["ENTRY_ID"] != "")
            if not valid_mask.any():
                print("[Uploader] Batch contained no valid 'ENTRY_ID' values.")
                return

            to_upload = to_upload.loc[valid_mask].copy()
            table_name = self.config["SNOWFLAKE"]["table_name"].upper()
            ids_to_check = to_upload["ENTRY_ID"].astype(str).unique().tolist()
            existing_ids = self._get_existing_entry_ids(table_name, ids_to_check)

            if existing_ids:
                new_records_df = to_upload[~to_upload["ENTRY_ID"].astype(str).isin(existing_ids)]
            else:
                new_records_df = to_upload

            if new_records_df.empty:
                print("[Uploader] Batch contained no new records (all were duplicates).")
                return

            # 🔍 Logging before upload
            print("[Uploader] Preview of upload:")
            print(new_records_df.head(3))
            print("Uploading to table:", table_name)
            print("Total new records:", len(new_records_df))

            # ✅ Wrapped upload
            try:
                success, nchunks, nrows, _ = write_pandas(self.conn, new_records_df, table_name, auto_create_table=True)
                print(f"[Uploader] write_pandas success={success}, chunks={nchunks}, rows={nrows}")
            except Exception as e:
                print(f"[Uploader] Snowflake upload failed: {e}")

        except Exception as e:
            print(f"An error occurred during batch upload: {e}")
            try:
                with self.batch_lock:
                    self.batch_dataframes.append(to_upload)
                print("[Uploader] Batch re-queued for retry on next interval.")
            except Exception as e2:
                print(f"[Uploader] Failed to re-queue batch after error: {e2}")

    def shutdown(self):
        print("[Uploader] Shutdown signaled. Performing final upload...")
        self.shutdown_event.set()
        self.uploader_thread.join()
        self.process_and_upload_batch()
