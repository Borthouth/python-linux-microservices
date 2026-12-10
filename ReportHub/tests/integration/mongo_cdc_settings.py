from config.settings import *

DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.sqlite3",
        "NAME": "/app/logs/reporthub-mongo-cdc-probe.sqlite3",
    }
}
