#!/bin/sh
# run a python script in a container - no need to install python or uv.   usage:  ./pydocker.sh <script>.py <options>
#   e.g.  ./pydocker.sh setupConnection.py                          (one time - creates the .env file in this folder)
#         ./pydocker.sh listAndCountCustomAttributes.py -v .env
# build the image first (one time, and again when pyproject.toml / uv.lock change):   docker build -t edc_py .
# this folder is mounted in the container, so the scripts read the connection settings from the .env file here and write their output here
# linux only: add --network=host if the catalog runs on this machine (localhost)
if [ -t 0 ]; then TTY="-i -t"; else TTY="-i"; fi   # a terminal is needed for prompts (setupConnection.py), not for scripts/schedulers
docker run --rm $TTY -v "$PWD":/usr/src/app:Z -w /usr/src/app edc_py python "$@"
