from os import environ
from secrets import token_urlsafe

SECRET_KEY = token_urlsafe()
INSTALLED_APPS = ["inventory", "django.contrib.auth", "django.contrib.contenttypes"]
DATABASES = {"default": {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}}
if environ.get("PGDATABASE"):
    DATABASES["default"] = {"ENGINE": "django.db.backends.postgresql", "NAME": environ["PGDATABASE"]}
