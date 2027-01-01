import sys, os

INTERP = "/var/www/u3787807/data/venv/bin/python"
if sys.executable != INTERP:
    os.execl(INTERP, INTERP, *sys.argv)

sys.path.insert(0, os.path.expanduser("~/Aikoindex"))
from web_server import app as application