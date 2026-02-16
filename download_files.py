import sys
import os
import argparse
import multiprocessing
from multiprocessing import Pool
from xml.dom.minidom import parse
from tqdm import tqdm

import requests
from concurrent.futures import ThreadPoolExecutor
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

root_url = "https://multimedia-commons.s3-us-west-2.amazonaws.com/"
error_file = 'file_errors.log'


def get_paths(index_f):
    """Return list of keys found in index xml file."""
    keys = []
    try:
        doc = parse(open(index_f, 'rb'))
        for content in doc.getElementsByTagName("Contents"):
            key_elem = content.getElementsByTagName("Key")[0].firstChild
            if key_elem:
                keys.append(key_elem.data)
        return keys
    except Exception as e:
        print(f"Error parsing {index_f}: {e}", file=sys.stderr)
        return []


def make_session(retries=3, backoff_factor=0.3, status_forcelist=(500, 502, 504)):
    s = requests.Session()
    retry = Retry(total=retries, read=retries, connect=retries, backoff_factor=backoff_factor,
                  status_forcelist=status_forcelist, allowed_methods=("GET",))
    adapter = HTTPAdapter(max_retries=retry)
    s.mount('http://', adapter)
    s.mount('https://', adapter)
    return s


def download_file(session, p, root_url=root_url, timeout=15):
    """Download a single file using the provided `requests` session. Returns 0 on success, 1 on error."""
    if os.path.isfile(p) and os.path.getsize(p) > 0:
        return 0
    url = root_url + p
    try:
        # ensure directory exists
        d = os.path.dirname(p)
        if d:
            os.makedirs(d, exist_ok=True)
        with session.get(url, stream=True, timeout=timeout) as r:
            r.raise_for_status()
            with open(p, 'wb') as f:
                for chunk in r.iter_content(chunk_size=1024 * 64):
                    if chunk:
                        f.write(chunk)
        return 0
    except Exception as e:
        return 1

if __name__ == '__main__':
    multiprocessing.freeze_support()
    
    parser = argparse.ArgumentParser("Download files for YFCC100M")
    parser.add_argument('-w', '--workers', type=int, default=None, help="Set number of multiprocessing workers")
    args = parser.parse_args()

    # Collect index files
    print("#.Collect index files in data/...")
    index_files = []
    for root, subdirs, files in os.walk("data/"):
        file_path = os.path.join(root, "index.xml")
        if os.path.exists(file_path):
            index_files.append(file_path)
    print(f"  \\__Found index files: {len(index_files)}")

    # Extract paths using multiprocessing: map each index file -> list of keys, then flatten
    print("#.Extract paths...")
    paths = []
    with Pool(args.workers) as pool:
        results = pool.map(get_paths, index_files)
    # results is a list of lists; flatten
    for sub in results:
        if sub:
            paths.extend(sub)

    print(f"  \\__Found paths: {len(paths)}")

    # count index files that produced no paths (possible parse/download errors)
    erroneous_index_files = sum(1 for r in results if not r)
    print(f"  \\__Erroneous index files: {erroneous_index_files}")

    if erroneous_index_files > 0:
        print("Run download_index.py to recover.")
        answer = input("Continue (enter) or quit (q): ")
        if answer.lower().startswith('q'):
            sys.exit(1)

    # Download files using a threaded session-based downloader (better for IO-bound work)
    print("#.Download files...")
    session = make_session()
    # choose reasonable default for threads when not provided
    workers = args.workers or min(32, max(4, (os.cpu_count() or 1) * 4))
    failed = []
    from concurrent.futures import as_completed

    with ThreadPoolExecutor(max_workers=workers) as executor:
        future_map = {executor.submit(download_file, session, p): p for p in paths}
        for fut in tqdm(as_completed(future_map), total=len(future_map)):
            p = future_map[fut]
            try:
                res = fut.result()
                if res != 0:
                    failed.append(p)
            except Exception:
                failed.append(p)

    errors = len(failed)
    print(f"  \\__Done! Errors: {errors}")
    if errors > 0:
        with open(error_file, 'a') as ef:
            for p in failed:
                ef.write(root_url + p + '\n')
        print(f"Wrote {errors} failed URLs to {error_file}")