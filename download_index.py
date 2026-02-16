import sys
import os
import os.path as osp
import argparse
import requests
from xml.dom.minidom import parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from tqdm import tqdm

root_url = "https://multimedia-commons.s3-us-west-2.amazonaws.com/?delimiter=/&prefix="
error_file = 'index_errors.log'


def make_session(retries=3, backoff_factor=0.3, status_forcelist=(500, 502, 504)):
    s = requests.Session()
    retry = Retry(total=5, read=5, connect=5, backoff_factor=1.0,
                  status_forcelist=status_forcelist, allowed_methods=("GET",))
    adapter = HTTPAdapter(max_retries=retry)
    s.mount('http://', adapter)
    s.mount('https://', adapter)
    return s


def get_index(d, session, timeout=15):
    """Download index.xml for directory `d` using `session`. Return 0 on success, 1 on failure."""
    os.makedirs(d, exist_ok=True)
    index = osp.join(d, "index.xml")
    # Remove empty/corrupted index.xml files
    if osp.isfile(index) and os.stat(index).st_size == 0:
        os.remove(index)
    url = root_url + d
    for attempt in range(5):
        try:
            with session.get(url, timeout=30, stream=True) as r:
                r.raise_for_status()
                tmp = index + '.part'
                with open(tmp, 'wb') as f:
                    for chunk in r.iter_content(chunk_size=1024 * 64):
                        if chunk:
                            f.write(chunk)
                os.replace(tmp, index)
            # Check if file is valid (non-empty)
            if osp.isfile(index) and os.stat(index).st_size > 0:
                return 0
        except Exception:
            pass
    with open(error_file, "a") as f:
        f.write(f"{url}\n")
    return 1


if __name__ == '__main__':
    parser = argparse.ArgumentParser("Download index files for YFCC100M")
    parser.add_argument('-s', '--subset', type=str, default='both', choices=('images', 'videos', 'both'),
                        help="Choose dataset subset to be downloaded")
    parser.add_argument('-w', '--workers', type=int, default=None, help="Set number of worker threads")
    args = parser.parse_args()

    print("#.Create data/ directory and download the root index xml file...")
    os.makedirs("data/", exist_ok=True)

    session = make_session()
    try:
        r = session.get(root_url + "data/index.xml", timeout=15)
        r.raise_for_status()
        with open("data/index.xml", 'wb') as f:
            f.write(r.content)
    except Exception as e:
        print(f"Failed to download root index: {e}")
        sys.exit(1)

    workers = args.workers or min(32, max(4, (os.cpu_count() or 1) * 4))

    # === Download index files for images subset ===
    if args.subset in ('images', 'both'):
        print("#.Create data/images/ directory and download images index file...")
        os.makedirs("data/images/", exist_ok=True)
        if not osp.isfile("data/images/index.xml"):
            get_index("data/images/", session)

        print("  \\__Get image directories list...", end="")
        try:
            image_directories = [common_prefix.getElementsByTagName("Prefix")[0].firstChild.data for common_prefix
                                 in parse(open("data/images/index.xml")).getElementsByTagName("CommonPrefixes")]
        except Exception:
            image_directories = []
        print(f"{len(image_directories)} image directories")

        print("#.Download image directories...")
        if osp.exists(error_file):
            os.remove(error_file)

        futures = []
        failed = 0
        total_tasks = 0
        progress_tracker = {}
        with ThreadPoolExecutor(max_workers=workers) as executor:
            for cur_img_dir in image_directories:
                os.makedirs(cur_img_dir, exist_ok=True)
                cur_img_dir_index = osp.join(cur_img_dir, 'index.xml')
                # schedule download of parent index if missing or empty
                if not osp.isfile(cur_img_dir_index) or os.stat(cur_img_dir_index).st_size == 0:
                    futures.append(executor.submit(get_index, cur_img_dir, session))
                    progress_tracker[cur_img_dir] = 'pending'
                    total_tasks += 1
                # attempt to parse subdirs (if index exists already)
                try:
                    cur_img_dir_subdirs = [common_prefix.getElementsByTagName("Prefix")[0].firstChild.data for common_prefix
                                           in parse(open(cur_img_dir_index)).getElementsByTagName("CommonPrefixes")]
                except Exception:
                    cur_img_dir_subdirs = []
                for sub in cur_img_dir_subdirs:
                    futures.append(executor.submit(get_index, sub, session))
                    progress_tracker[sub] = 'pending'
                    total_tasks += 1

            completed = 0
            with tqdm(total=total_tasks, desc="Downloading image index files", unit="file") as pbar:
                for fut in as_completed(futures):
                    try:
                        result = fut.result()
                        completed += 1
                        pbar.update(1)
                        # Update tracker
                        for k in progress_tracker:
                            if progress_tracker[k] == 'pending':
                                progress_tracker[k] = 'done' if result == 0 else 'error'
                                break
                        if result != 0:
                            failed += 1
                    except Exception:
                        failed += 1
                        completed += 1
                        pbar.update(1)

        print(f"  \__Done! Errors for {failed} image index files.")
        if failed > 0:
            print("      Run the script again until no errors found.")
        # Optionally, print progress tracker summary
        print("Progress tracker summary:")
        print(f"Total: {total_tasks}, Completed: {completed}, Failed: {failed}")
        print(f"Sample tracker: {dict(list(progress_tracker.items())[:10])}")

    # === Download index files for videos subset ===
    if args.subset in ('videos', 'both'):
        print("#.Create data/videos/ directory and download videos index file...")
        os.makedirs("data/videos/", exist_ok=True)
        print("  \\__.Get video categories...")
        if not osp.isfile("data/videos/index.xml"):
            get_index("data/videos/", session)
        try:
            video_dir_categories = [common_prefix.getElementsByTagName("Prefix")[0].firstChild.data for common_prefix
                                    in parse(open("data/videos/index.xml")).getElementsByTagName("CommonPrefixes")]
        except Exception:
            video_dir_categories = []

        if not video_dir_categories:
            print("No video categories found in data/videos/index.xml")
        else:
            # keyframes
            print("       \\__.Get {}...".format(video_dir_categories[0]))
            keyframes_dir = video_dir_categories[0]
            os.makedirs(keyframes_dir, exist_ok=True)
            get_index(keyframes_dir, session)
            try:
                keyframes_dir_subdirs = [common_prefix.getElementsByTagName("Prefix")[0].firstChild.data for common_prefix
                                         in parse(open(osp.join(keyframes_dir, 'index.xml'))).getElementsByTagName("CommonPrefixes")]
            except Exception:
                keyframes_dir_subdirs = []

            failed = 0
            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures = [executor.submit(get_index, sub, session) for sub in keyframes_dir_subdirs]
                for fut in tqdm(as_completed(futures), total=len(futures)):
                    try:
                        if fut.result() != 0:
                            failed += 1
                    except Exception:
                        failed += 1

            # Download keyframes subdirs and their subdirs
            for cur_dir in tqdm(keyframes_dir_subdirs):
                os.makedirs(cur_dir, exist_ok=True)
                cur_dir_index = osp.join(cur_dir, 'index.xml')
                if not osp.isfile(cur_dir_index):
                    get_index(cur_dir, session)
                try:
                    cur_dir_subdirs = [common_prefix.getElementsByTagName("Prefix")[0].firstChild.data for common_prefix
                                       in parse(open(cur_dir_index)).getElementsByTagName("CommonPrefixes")]
                except Exception:
                    cur_dir_subdirs = []
                with ThreadPoolExecutor(max_workers=workers) as executor:
                    futures = [executor.submit(get_index, sub, session) for sub in cur_dir_subdirs]
                    for fut in as_completed(futures):
                        try:
                            if fut.result() != 0:
                                failed += 1
                        except Exception:
                            failed += 1

            print(f"       \\__Done keyframes errors: {failed}")

            # metadata
            if len(video_dir_categories) > 1:
                print("       \\__.Get {}...".format(video_dir_categories[1]))
                metadata_dir = video_dir_categories[1]
                os.makedirs(metadata_dir, exist_ok=True)
                get_index(metadata_dir, session)

            # mp4
            if len(video_dir_categories) > 2:
                print("       \\__.Get {}...".format(video_dir_categories[2]))
                mp4_dir = video_dir_categories[2]
                os.makedirs(mp4_dir, exist_ok=True)
                get_index(mp4_dir, session)
                try:
                    mp4_dir_subdirs = [common_prefix.getElementsByTagName("Prefix")[0].firstChild.data for common_prefix
                                       in parse(open(osp.join(mp4_dir, 'index.xml'))).getElementsByTagName("CommonPrefixes")]
                except Exception:
                    mp4_dir_subdirs = []

                with ThreadPoolExecutor(max_workers=workers) as executor:
                    futures = [executor.submit(get_index, sub, session) for sub in mp4_dir_subdirs]
                    for fut in tqdm(as_completed(futures), total=len(futures)):
                        try:
                            fut.result()
                        except Exception:
                            pass
