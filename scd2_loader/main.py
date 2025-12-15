from scd2_loader import SCD2Loader
from config import CONFIG

if __name__ == "__main__":
    loader = SCD2Loader(CONFIG)
    loader.process_all_snapshots()
