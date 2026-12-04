ARG PYTHON_IMAGE=python:3.12-slim
FROM ${PYTHON_IMAGE}
WORKDIR /app
COPY . /app
RUN pip install --disable-pip-version-check --no-cache-dir --find-links=/app -r requirements.txt
CMD ["python","-u","server.py"]
