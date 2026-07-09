# decoder_main_auto.py (patched)

import os
import re
import signal
import threading
import time
import configparser
from datetime import datetime
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
from decoder2 import follow_json_file, saveEntries, extract_date
from new_data_to_snwflk import Pipeline

def load_configuration(config_path):
    config = configparser.ConfigParser()
    config.read(config_path)
    raw_data_dir = config.get('DIRECTORIES', 'raw_data_directory')
    routers = [r.strip() for r in config.get('SETTINGS', 'routers_to_process').split(',') if r.strip()]
    force_reprocess = config.getboolean('SETTINGS', 'force_reprocess_historical', fallback=False)
    return raw_data_dir, routers, force_reprocess

class NewFileHandler(FileSystemEventHandler):
    def __init__(self, new_file_event, router_name):
        self.new_file_event = new_file_event
        self.router_name = router_name

    def on_created(self, event):
        if not event.is_directory and os.path.basename(event.src_path).startswith(self.router_name):
            #print(f"[Watcher-{self.router_name}] Detected new file: {event.src_path}")
            self.new_file_event.set()

def find_and_sort_files(json_directory, router):
    try:
        pattern = re.compile(rf"^{re.escape(router)}_\d{{4}}-\d{{2}}-\d{{2}}\.jsonl$")
        files = [f for f in os.listdir(json_directory) if pattern.match(f)]
        return sorted(files, key=extract_date)
    except Exception as e:
        print(f"[Error] Failed to list/sort files for router {router}: {e}")
        return []

def read_progress(router):
    progress_file = f"progress_{router}.txt"
    if not os.path.exists(progress_file):
        return None, 0
    try:
        with open(progress_file, 'r') as f:
            lines = f.read().splitlines()
        file_line = next((l for l in lines if l.startswith("Last processed file: ")), None)
        idx_line = next((l for l in lines if l.startswith("Last processed entry index: ")), None)
        if file_line and idx_line:
            return file_line.split(": ", 1)[1].strip(), int(idx_line.split(": ", 1)[1])
    except Exception as e:
        print(f"[{router}] Error reading progress file {progress_file}: {e}. Starting fresh.")
    return None, 0

def start_file_watcher(json_dir, new_file_event, router_name):
    event_handler = NewFileHandler(new_file_event, router_name)
    observer = Observer()
    observer.schedule(event_handler, json_dir, recursive=False)
    observer.start()
    return observer

def process_router(router, shutdown_event, new_file_event, config_path, raw_data_dir, force_reprocess):
    #print(f"Starting router thread: {router}")
    try:
        pipeline = Pipeline(config_path=config_path)
    except Exception as e:
        print(f"CRITICAL: [{router}] Failed to initialize Snowflake pipeline: {e}. Thread exiting.")
        return

    last_processed_file, last_processed_index = read_progress(router)
    observer = start_file_watcher(raw_data_dir, new_file_event, router)

    try:
        while not shutdown_event.is_set():
            new_file_event.clear()
            sorted_files = find_and_sort_files(raw_data_dir, router)
            if not sorted_files:
                print(f"[{router}] No files found. Waiting...")
                new_file_event.wait(timeout=60)
                continue

            start_from_idx = sorted_files.index(last_processed_file) if last_processed_file in sorted_files else 0
            if force_reprocess and start_from_idx > 0:
                print(f"[{router}] Forcing backlog reprocessing.")
                start_from_idx = 0

            for i in range(start_from_idx, len(sorted_files)):
                if shutdown_event.is_set() or new_file_event.is_set():
                    break
                current_file = sorted_files[i]
                file_path = os.path.join(raw_data_dir, current_file)
                start_line = last_processed_index if current_file == last_processed_file else 0
                should_tail_file = (i == len(sorted_files) - 1)
                #print(f"[{router}] Processing {'(and tailing) ' if should_tail_file else ''}file: {current_file} from line {start_line}")
                date_for_data = extract_date(current_file).strftime('%Y-%m-%d')
                entry_feed = follow_json_file(file_path, router, should_tail_file, start_line, shutdown_event, new_file_event)
                final_index = saveEntries(entry_feed, router, date_for_data, pipeline, current_file)

                # 🔥 Force upload after each batch
                #print(f"[{router}] Forcing upload after batch...")
                pipeline.process_and_upload_batch()

                last_processed_file = current_file
                last_processed_index = final_index

            if not shutdown_event.is_set() and not new_file_event.is_set():
                new_file_event.wait()
    finally:
        print(f"[{router}] Shutting down thread...")
        try:
            pipeline.shutdown()
        except AttributeError:
            print(f"[{router}] WARNING: pipeline.shutdown() not found.")
        observer.stop()
        observer.join()
        print(f"[{router}] Watcher stopped. Thread finished.")

def main():
    print("Starting Decoder-to-Snowflake Pipeline...")
    config_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "config.ini")
    try:
        raw_data_directory, routers_to_process, force_reprocess = load_configuration(config_path)
        if force_reprocess:
            print("INFO: 'force_reprocess_historical' is enabled.")
    except (FileNotFoundError, ValueError) as e:
        print(f"CRITICAL ERROR: {e}")
        return

    shutdown_event = threading.Event()

    def handle_exit(sig, frame):
        print("\nShutdown requested. Signaling all threads to stop...")
        shutdown_event.set()
        for t in threading.enumerate():
            if hasattr(t, 'new_file_event'):
                t.new_file_event.set()

    signal.signal(signal.SIGINT, handle_exit)
    signal.signal(signal.SIGTERM, handle_exit)

    threads = []
    for router in routers_to_process:
        new_file_event = threading.Event()
        t = threading.Thread(target=process_router, args=(router, shutdown_event, new_file_event, config_path, raw_data_directory, force_reprocess))
        t.new_file_event = new_file_event
        t.start()
        threads.append(t)

    while not shutdown_event.is_set():
        if not any(t.is_alive() for t in threads):
            print("All router threads have exited. Shutting down main thread.")
            break
        time.sleep(1)

    print("Waiting for all router threads to finish...")
    for t in threads:
        t.join()
    print("All routers shut down gracefully.")

if __name__ == "__main__":
    main()
