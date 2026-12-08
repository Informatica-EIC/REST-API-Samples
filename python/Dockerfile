# image to run the python scripts in a container (see pydocker.sh / pydocker.ps1)
#   build (one time, and again when pyproject.toml / uv.lock change):   docker build -t edc_py .
# the packages are installed from pyproject.toml / uv.lock with uv (python 3.12 = .python-version);
# the scripts are not copied into the image - the folder is mounted when the container runs
FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PATH="/opt/venv/bin:$PATH"

WORKDIR /usr/src/app
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-install-project --no-cache
