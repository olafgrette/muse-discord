#!/usr/bin/env python3
"""Set the bot's Discord avatar from a local image file.

Usage: set-bot-avatar.py [image_path]
Defaults to the owner's active Muse avatar. Reuses discord-api.py's
token loading and api() helper; the token never leaves the process.
"""
import base64
import importlib.util
import mimetypes
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location(
    "discord_api", os.path.join(HERE, "discord-api.py"))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

DEFAULT_AVATAR = os.path.expanduser(
    "~/workspace/avatars/avatar-1790143608230493627-5.webp")

path = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_AVATAR
ctype = mimetypes.guess_type(path)[0] or "image/png"
with open(path, "rb") as f:
    data = base64.b64encode(f.read()).decode()

me = mod.api("PATCH", "/users/@me",
             {"avatar": "data:%s;base64,%s" % (ctype, data)})
print("avatar updated for %s (id %s): avatar hash %s"
      % (me.get("username"), me.get("id"), me.get("avatar")))
