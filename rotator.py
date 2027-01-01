import time
from db import rotate_counters, promote_and_cleanup

if __name__ == "__main__":
    # раз в 24ч
    rotate_counters()
    # промоушен и очистка (можно чаще)
    promote_and_cleanup()
    print("rotation + promote + cleanup done")