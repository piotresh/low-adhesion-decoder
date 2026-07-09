import json
import base64
import os
import time
from datetime import datetime
import re
import pandas as pd
from new_data_to_snwflk import Pipeline


from maskshift_functions import *

def extract_date(file_name):
    """Extracts a date from a filename string."""
    match = re.search(r'\d{4}-\d{2}-\d{2}', file_name)
    if not match: raise ValueError(f"No date found in filename: {file_name}")
    return datetime.strptime(match.group(), '%Y-%m-%d')

RE_BASE64 = "^([A-Za-z0-9+/]{4})*([A-Za-z0-9+/]{3}=|[A-Za-z0-9+/]{2}==)?$"
def likeBase64(s:str) -> bool:
    return False if s is None or not re.search(RE_BASE64, s) else True

def check_format_entry(data) -> bool:
    """Validate the public JSONL telemetry envelope."""
    if not isinstance(data, dict): return False
    expected_top_keys = {"topic", "payload"}
    if not expected_top_keys.issubset(data.keys()): return False
    if not isinstance(data["topic"], str): return False
    payload = data.get("payload")
    if not isinstance(payload, dict): return False
    expected_payload_keys = {"latitude", "longitude", "timestamp", "packet"}
    if not expected_payload_keys.issubset(payload.keys()): return False
    if not isinstance(payload["latitude"], (float, int)) or not isinstance(payload["longitude"], (float, int)): return False
    if not likeBase64(payload["packet"]): return False
    return True

def extractPayload(entry):
    """Extract and decode the base64 UDP payload."""
    data = entry["payload"]["packet"]
    byteString = base64.b64decode(data.encode('utf-8'))
    return byteString

class DissectionNode:
    def __init__(self, name, value=None):
        self.name = name
        self.value = value
        self.children = []
    def add_child(self, child_node):
        self.children.append(child_node)

def dissector(byteString):
    root = DissectionNode("ESRA")
    offset = 0
    lookup = {}
    canID_lookup = {}

    def buildDict(node, target_dict):
        target_dict[node.name] = node.value
        for child in node.children:
            buildDict(child, target_dict)

    if len(byteString) < 9: return root, canID_lookup
    root.add_child(DissectionNode("Number of Pending Frames", byteString[offset:1]))
    offset += 1
    root.add_child(DissectionNode("UDP Frame Counter", byteString[offset:5]))
    offset += 4
    root.add_child(DissectionNode("Number of CANIDs", byteString[offset:9]))
    offset += 4
    buildDict(root, lookup)

    num_can_ids = int.from_bytes(lookup.get('Number of CANIDs', b'\x00'), 'little')
    for _ in range(num_can_ids):
        if offset + 4 > len(byteString): break
        can_id_bytes = byteString[offset:offset+4]
        offset += 4
        canID = DissectionNode("canID", can_id_bytes)
        canID_lookup[can_id_bytes] = canID
        root.add_child(canID)
        
        if offset + 2 > len(byteString): break
        canID.add_child(DissectionNode("Size", byteString[offset:offset+1]))
        size_val = int.from_bytes(byteString[offset:offset+1], 'little')
        offset += 1
        canID.add_child(DissectionNode("CAN Type", byteString[offset:offset+1]))
        offset += 1
        
        if offset + size_val > len(byteString): break
        canID.add_child(DissectionNode("CAN Data", byteString[offset:offset+size_val]))
        offset += size_val
        
    return root, canID_lookup

def get_can_data_for_id(canid_lookup, can_id_bytes):
    node = canid_lookup.get(can_id_bytes)
    if not node: return None
    for child in node.children:
        if child.name == "CAN Data":
            return child.value

def payloadProcesser(byteString):

    _, canID_map = dissector(byteString)
    finalDict = {}

    CAN_PROCESSORS = [
        (b'\x81\x02\x00\x00', extract0281), (b'\xc2\x00\x00\x00', extract00c2),
        (b'\xc9\x00\x00\x00', extract00c9), (b'\xc8\x05\x00\x00', extract05c8),
        (b'\xc2\x02\x00\x00', extract02c2), (b'\xc1\x05\x00\x00', extract05c1),
        (b'\x03\x03\x00\x00', extract0303), (b'\x01\x06\x00\x00', extract0601),
        (b'\x41\x06\x00\x00', extract0641), (b'\xc1\x02\x00\x00', extract02c1),
        (b'\x08\x06\x00\x00', extract0608), (b'\x48\x06\x00\x00', extract0648)
    ]

    for can_id_bytes, extractor_func in CAN_PROCESSORS:
        can_data = get_can_data_for_id(canID_map, can_id_bytes)
        if can_data:
            try:
                extracted_dict = extractor_func(can_data)
                if extracted_dict:
                    finalDict.update(extracted_dict)
            except Exception:
                pass
    return finalDict

# --- SERVER WORKFLOW from here down ---
def follow_json_file(file, router, follow_live=True, starting_index=0, shutdown_event=None, new_file_event=None):
    if not os.path.isfile(file):
        print(f"Error: File '{file}' does not exist.")
        return

    with open(file, 'r', errors='ignore') as f:
        if starting_index > 0:
            for i, _ in enumerate(f):
                if i >= starting_index - 1: break
        
        file_index = starting_index
        while True:
            if (shutdown_event and shutdown_event.is_set()) or (new_file_event and new_file_event.is_set()):
                break
            line = f.readline()
            if not line:
                if follow_live:
                    time.sleep(1)
                    continue
                else:
                    break
            try:
                entry = json.loads(line)
                if "diagnostics" not in entry.get("topic", "") and check_format_entry(entry):
                    yield entry, file_index + 1
                file_index += 1
            except (json.JSONDecodeError, KeyError) as e:
                print(f"[{router}] Skipping malformed line {file_index + 1}: {e}")
                file_index += 1

def save_progress(router, current_file, file_index):
    progress_file = f'progress_{router}.txt'
    try:
        with open(progress_file, 'w') as f:
            f.write(f"Last processed file: {os.path.basename(current_file)}\n")
            f.write(f"Last processed entry index: {file_index}\n")
    except IOError as e:
        print(f"[{router}] Could not write to progress file {progress_file}: {e}")

def queue_batch_for_upload(batch, pipeline):
    if not batch: return
    df = pd.DataFrame(batch)
    try:
        pipeline.add_to_batch(df)
    except Exception as e:
        print(f"Failed to add batch to Snowflake queue: {e}")

def saveEntries(entry_feed, router, date_str, pipeline, current_file):
    batch_size = 10000
    batch = []
    last_saved_index = 0

    for entry, file_index in entry_feed:
        try:
            payload = entry.get("payload", {})
            target_byteString = extractPayload(entry)
            decoded_payload = payloadProcesser(target_byteString)

            processed_entry = {
                "ENTRY_ID": f"{file_index:07}_{router}_{date_str}",
                "INDEX": file_index,
                "TIMESTAMP": payload.get("timestamp"),
                "TOPIC": entry.get("topic"),
                "LATITUDE": payload.get("latitude"),
                "LONGITUDE": payload.get("longitude")
            }
            processed_entry.update(decoded_payload)
            batch.append(processed_entry)
            last_saved_index = file_index

            if len(batch) >= batch_size:
                queue_batch_for_upload(batch, pipeline)
                save_progress(router, current_file, last_saved_index)
                print(f"[{router}] Processed up to index {last_saved_index} in {os.path.basename(current_file)}")
                batch = []
                pipeline.process_and_upload_batch()
        except Exception as e:
            print(f"[{router}] CRITICAL ERROR processing entry at index {file_index}: {e}. Skipping entry.")

    if batch:
        queue_batch_for_upload(batch, pipeline)
        save_progress(router, current_file, last_saved_index)

    if last_saved_index > 0:
        print(f"[{router}] Finished reading {os.path.basename(current_file)}. Last index: {last_saved_index}")

    return last_saved_index

