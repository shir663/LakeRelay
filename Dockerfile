FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY relay.py test_relay.py ./
RUN python -m unittest -v
ENTRYPOINT ["python","relay.py"]
